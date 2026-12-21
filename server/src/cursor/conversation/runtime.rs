//! Owns the current Run and coordinates the Conversation lifecycle.
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    cursor::{
        checkpoint::CheckpointBuilder,
        compile,
        protocol::proto::agent::v1 as pb,
        services::{blob_sync::BlobSynchronizer, context_sync::RequestContextSynchronizer},
        tools::{
            codec, compat,
            runtime::CursorToolRuntime,
            tool_call_result::{tool_result_channel, ToolResultReceiver, ToolResultSender},
            ClientToolEvent, ToolDispatcher,
        },
        transport::{OrderedInbox, TransportHandle},
    },
    run::{CommandResult, RunEngine, RunHandle, RunPhase},
};

use super::{
    CompiledMessages, ConversationDependencies, ConversationOutput, ConversationOutputDependencies,
    ConversationRegistry, MessageDelivery, RunFinish, TransportCommand, TransportFinish,
};

pub struct ConversationRuntime;

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;

const CONTINUATION_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Clone)]
struct RunGeneration {
    id: u64,
    request: pb::AgentRunRequest,
    superseded: CancellationToken,
    finished: CancellationToken,
    run: Arc<parking_lot::Mutex<Option<RunHandle>>>,
    results: ToolResultSender,
    runtime_actions: mpsc::UnboundedSender<pb::ConversationAction>,
    tool_runtime: CursorToolRuntime,
    tools: ToolDispatcher,
}

struct FinishGeneration(CancellationToken);

struct TransportActorGuard(TransportHandle);

impl Drop for TransportActorGuard {
    fn drop(&mut self) {
        self.0.mark_disconnected();
        self.0.close_transport();
    }
}

impl Drop for FinishGeneration {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl ConversationRuntime {
    pub(crate) fn spawn(
        registry: ConversationRegistry,
        handle: TransportHandle,
        mut receiver: mpsc::Receiver<TransportCommand>,
    ) {
        tokio::spawn(async move {
            let _actor_guard = TransportActorGuard(handle.clone());
            let dependencies = registry.dependencies().clone();
            let blob_sync = BlobSynchronizer::new(
                handle.request_id().into(),
                dependencies.store.clone(),
                handle.clone(),
            );
            let mut inbox = OrderedInbox::starting_at(0);
            let tool_runtime_factory = CursorToolRuntime::default();
            let context_sync = RequestContextSynchronizer::new(
                handle.clone(),
                dependencies.store.clone(),
                tool_runtime_factory.clone(),
            );
            let mut current = None::<RunGeneration>;
            let mut next_generation = 1_u64;
            let mut pending_finish = None::<(u64, TransportFinish)>;
            let mut draining = false;
            let mut waiting_for_action = false;
            loop {
                let command = if draining {
                    if !handle.admissions_drained() {
                        tokio::select! {
                            command = receiver.recv() => match command {
                                Some(command) => command,
                                None => {
                                    finish_pending(&handle, &current, pending_finish.take());
                                    break;
                                }
                            },
                            _ = handle.wait_admissions_drained() => continue,
                        }
                    } else {
                        handle.mark_draining();
                        match receiver.try_recv() {
                            Ok(command) => command,
                            Err(mpsc::error::TryRecvError::Empty)
                            | Err(mpsc::error::TryRecvError::Disconnected) => {
                                finish_pending(&handle, &current, pending_finish.take());
                                break;
                            }
                        }
                    }
                } else if waiting_for_action {
                    tokio::select! {
                        command = receiver.recv() => match command {
                            Some(command) => command,
                            None => {
                                handle.mark_disconnected();
                                super::finish_success(&handle);
                                break;
                            }
                        },
                        _ = tokio::time::sleep(CONTINUATION_IDLE_TIMEOUT) => {
                            let Some(generation) = current.as_ref() else {
                                super::finish_success(&handle);
                                break;
                            };
                            handle.begin_close();
                            pending_finish = Some((generation.id, TransportFinish::Success));
                            draining = true;
                            waiting_for_action = false;
                            continue;
                        }
                    }
                } else {
                    match receiver.recv().await {
                        Some(command) => command,
                        None => {
                            handle.mark_disconnected();
                            if let Some(generation) = current.as_ref() {
                                tracing::info!(
                                    request_id = handle.request_id(),
                                    generation = generation.id,
                                    "transport command channel closed while generation active"
                                );
                                generation.superseded.cancel();
                                if let Some(run) = generation.run.lock().clone() {
                                    run.cancel();
                                }
                            }
                            super::finish_cancelled(&handle).ok();
                            break;
                        }
                    }
                };
                match command {
                    TransportCommand::Disconnect => {
                        handle.mark_disconnected();
                        let turn_completed = waiting_for_action
                            || current.as_ref().is_some_and(|generation| {
                                generation
                                    .run
                                    .lock()
                                    .as_ref()
                                    .is_none_or(|run| run.phase() != RunPhase::Running)
                            });
                        if let Some(generation) = current.as_ref() {
                            if !turn_completed {
                                tracing::info!(
                                    request_id = handle.request_id(),
                                    generation = generation.id,
                                    "client disconnected while generation active"
                                );
                            }
                            generation.superseded.cancel();
                            if let Some(run) = generation.run.lock().clone() {
                                run.cancel();
                            }
                            for id in generation.tool_runtime.drain_running().await {
                                let _ = handle.emit(&codec::abort(id));
                            }
                        }
                        if turn_completed {
                            super::finish_success(&handle);
                        } else {
                            super::finish_cancelled(&handle).ok();
                        }
                        break;
                    }
                    TransportCommand::RunFinished { generation, finish } => {
                        if current
                            .as_ref()
                            .is_none_or(|current| current.id != generation)
                        {
                            continue;
                        }
                        match finish {
                            RunFinish::TurnCompleted => {
                                pending_finish = None;
                                draining = false;
                                waiting_for_action = true;
                            }
                            RunFinish::Transport(finish) => {
                                waiting_for_action = false;
                                handle.begin_close();
                                pending_finish = Some((generation, finish));
                                draining = true;
                            }
                        }
                    }
                    TransportCommand::Append { seqno, message } => {
                        for (seqno, mut message) in inbox.push(seqno, *message) {
                            if handle.parent().is_some()
                                || current.as_ref().is_some_and(|generation| {
                                    generation.request.subagent_type_name.is_some()
                                })
                            {
                                if let Some(
                                    pb::agent_client_message::Message::ConversationAction(action),
                                ) = message.message.as_mut()
                                {
                                    compile::normalize_subagent_message(
                                        action,
                                        &format!("subagent:{}:{seqno}", handle.request_id()),
                                    );
                                }
                            }
                            {
                                match message.message {
                                    Some(pb::agent_client_message::Message::RunRequest(
                                        request,
                                    )) => {
                                        let conversation_id =
                                            request.conversation_id.clone().unwrap_or_default();
                                        let message_id = turn_user_message_id(&request);
                                        let rejected = !conversation_id.is_empty()
                                            && registry
                                                .user_stop_rejects(
                                                    &conversation_id,
                                                    message_id.as_deref(),
                                                )
                                                .await;
                                        // The stopping stream still has to finish as canceled.
                                        // A new connection has no generation yet and must answer this replay.
                                        if rejected && (draining || current.is_some()) {
                                            continue;
                                        }
                                        waiting_for_action = false;
                                        if draining {
                                            handle.reopen();
                                            draining = false;
                                            pending_finish = None;
                                        }
                                        if let Some(conversation_id) =
                                            request.conversation_id.as_deref()
                                        {
                                            if let Err(error) =
                                                handle.set_conversation_id(conversation_id)
                                            {
                                                tracing::error!(
                                                    request_id = handle.request_id(),
                                                    %error,
                                                    "invalid Cursor conversation id"
                                                );
                                                let _ = super::finish_failed(&handle, &error);
                                                return;
                                            }
                                        }
                                        start_generation(
                                            &registry,
                                            &handle,
                                            &dependencies,
                                            &blob_sync,
                                            &context_sync,
                                            &tool_runtime_factory,
                                            &mut current,
                                            &mut next_generation,
                                            request,
                                        )
                                        .await;
                                    }
                                    Some(pb::agent_client_message::Message::ExecClientMessage(
                                        message,
                                    )) => {
                                        if context_sync.handle_client(&message) {
                                            continue;
                                        }
                                        let Some(generation) = current.as_ref() else {
                                            continue;
                                        };
                                        match codec::client_event(
                                            &message,
                                            &generation.tool_runtime,
                                        )
                                        .await
                                        {
                                            Ok(codec::ClientExecEvent::Delta(message)) => {
                                                let _ = handle.emit(&message);
                                            }
                                            Ok(codec::ClientExecEvent::Message(message)) => {
                                                let _ = handle.emit(&message);
                                            }
                                            Ok(codec::ClientExecEvent::Completed(result)) => {
                                                generation.results.send(*result)
                                            }
                                            Ok(codec::ClientExecEvent::Pending) => {}
                                            Err(error) => generation.results.send_error(error),
                                        }
                                    }
                                    Some(
                                        pb::agent_client_message::Message::ExecClientControlMessage(
                                            message,
                                        ),
                                    ) => {
                                        use pb::exec_client_control_message::Message;
                                        match message.message {
                                            Some(Message::StreamClose(close)) => {
                                                if context_sync.handle_stream_close(close.id) {
                                                    continue;
                                                }
                                                let Some(generation) = current.as_ref() else {
                                                    continue;
                                                };
                                                match codec::stream_closed(
                                                    close.id,
                                                    &generation.tool_runtime,
                                                )
                                                .await
                                                {
                                                    Ok(Some(completion)) => {
                                                        generation.results.send(completion)
                                                    }
                                                    Ok(None) => {}
                                                    Err(error) => {
                                                        generation.results.send_error(error)
                                                    }
                                                }
                                            }
                                            Some(Message::Throw(throw)) => {
                                                if context_sync.handle_throw(
                                                    throw.id,
                                                    format!(
                                                        "Cursor request context failed: {}",
                                                        throw.error
                                                    ),
                                                ) {
                                                    continue;
                                                }
                                                let Some(generation) = current.as_ref() else {
                                                    continue;
                                                };
                                                if generation
                                                    .tool_runtime
                                                    .is_interrupted(throw.id)
                                                    .await
                                                {
                                                    generation
                                                        .tool_runtime
                                                        .discard_exec(throw.id)
                                                        .await;
                                                    continue;
                                                }
                                                match generation
                                                    .tool_runtime
                                                    .take_exec(throw.id)
                                                    .await
                                                {
                                                    Some(pending) => generation.results.send(
                                                        compat::failure_with_message(
                                                            &pending.call,
                                                            format!(
                                                                "Exec {} failed: {}",
                                                                pending.call.call_id, throw.error
                                                            ),
                                                        ),
                                                    ),
                                                    None => tracing::warn!(
                                                        id = throw.id,
                                                        "ignoring failure for unknown tool execution"
                                                    ),
                                                }
                                            }
                                            Some(Message::Heartbeat(_)) | None => {}
                                        }
                                    }
                                    Some(
                                        pb::agent_client_message::Message::InteractionResponse(
                                            message,
                                        ),
                                    ) => {
                                        let Some(generation) = current.as_ref() else {
                                            continue;
                                        };
                                        match generation.tools.interaction_response(&message).await
                                        {
                                            Ok(ClientToolEvent::Completed(completion)) => {
                                                generation.results.send(*completion)
                                            }
                                            Ok(ClientToolEvent::Pending) => {}
                                            Err(error) => generation.results.send_error(error),
                                        }
                                    }
                                    Some(pb::agent_client_message::Message::KvClientMessage(
                                        message,
                                    )) => {
                                        let _ = blob_sync.handle_client(message).await;
                                    }
                                    // TODO: ConversationAction has two different delivery paths that
                                    // must not be conflated:
                                    //
                                    // 1. AgentRunRequest.action starts/resumes a Run. compile::prepare
                                    //    currently consumes UserMessageAction,
                                    //    BackgroundTaskCompletionAction, SummarizeAction and
                                    //    ExecutePlanAction. ResumeAction only works indirectly through
                                    //    the absence of a new runtime event and still needs an explicit
                                    //    implementation that consumes ResumeAction.request_context.
                                    // 2. AgentClientMessage::ConversationAction arrives while a Bidi Run
                                    //    is already active and needs a runtime dispatcher here. Supporting
                                    //    an Action in compile::prepare does not mean this path supports it.
                                    //
                                    // Cursor 3.16 sends a queued follow-up as InjectContextAction.
                                    // It targets expected_run_id and asks the active Run to yield to the
                                    // queued message. The session owns this path because interruption must
                                    // abort active execs and publish a recoverable checkpoint before the
                                    // old Run ends. It must not be reduced to handle.cancel() here.
                                    //
                                    // The remaining unimplemented Action variants are
                                    // ShellCommandAction, StartPlanAction,
                                    // AsyncAskQuestionCompletionAction, BackgroundShellAction,
                                    // BackgroundSubagentAction,
                                    // SubscriptionNotificationAction and GoalContinuationAction.
                                    // Variants whose wire behavior is not captured yet need evidence
                                    // before assigning semantics. Every unsupported runtime Action must
                                    // return an explicit Protocol Error rather than falling through silently.
                                    Some(
                                        pb::agent_client_message::Message::ConversationAction(
                                            conversation_action,
                                        ),
                                    ) => match conversation_action.action.clone() {
                                        Some(
                                            pb::conversation_action::Action::UserMessageAction(_),
                                        ) => {
                                            let delivered_to_active_run =
                                                current.as_ref().is_some_and(|generation| {
                                                    let run = generation.run.lock();
                                                    let preparing = run.is_none()
                                                        && !waiting_for_action
                                                        && !generation.finished.is_cancelled();
                                                    let running = run.as_ref().is_some_and(|run| {
                                                        run.phase() == RunPhase::Running
                                                    });
                                                    drop(run);
                                                    (preparing || running)
                                                        && generation
                                                            .runtime_actions
                                                            .send(conversation_action.clone())
                                                            .is_ok()
                                                });
                                            if delivered_to_active_run {
                                                continue;
                                            }
                                            let Some(previous) = current.as_ref() else {
                                                continue;
                                            };
                                            let mut request = previous.request.clone();
                                            request.action = Some(conversation_action);
                                            request.conversation_state = None;
                                            request.pre_fetched_blobs.clear();
                                            waiting_for_action = false;
                                            if draining {
                                                handle.reopen();
                                                draining = false;
                                                pending_finish = None;
                                            }
                                            start_generation(
                                                &registry,
                                                &handle,
                                                &dependencies,
                                                &blob_sync,
                                                &context_sync,
                                                &tool_runtime_factory,
                                                &mut current,
                                                &mut next_generation,
                                                request,
                                            )
                                            .await;
                                        }
                                        Some(pb::conversation_action::Action::CancelAction(_)) => {
                                            if let Some(generation) = current.as_ref() {
                                                let run = generation.run.lock().clone();
                                                if run.is_some() || !waiting_for_action {
                                                    if let Some(conversation_id) = generation
                                                        .request
                                                        .conversation_id
                                                        .as_deref()
                                                    {
                                                        registry
                                                            .note_user_stop(
                                                                conversation_id,
                                                                turn_user_message_id(
                                                                    &generation.request,
                                                                ),
                                                            )
                                                            .await;
                                                    }
                                                }
                                                if let Some(run) = run {
                                                    run.cancel();
                                                } else if !waiting_for_action {
                                                    // Preparation has no RunHandle yet. A completed turn
                                                    // is waiting_for_action and must stay open.
                                                    generation.superseded.cancel();
                                                    if let Some(run) = generation.run.lock().clone()
                                                    {
                                                        run.cancel();
                                                    }
                                                    handle.begin_close();
                                                    pending_finish = Some((
                                                        generation.id,
                                                        TransportFinish::Cancelled,
                                                    ));
                                                    draining = true;
                                                    waiting_for_action = false;
                                                }
                                                for id in
                                                    generation.tool_runtime.drain_running().await
                                                {
                                                    let _ = handle.emit(&codec::abort(id));
                                                }
                                            }
                                        }
                                        Some(
                                            pb::conversation_action::Action::InjectContextAction(_),
                                        ) => {
                                            let Some(generation) = current.as_ref() else {
                                                continue;
                                            };
                                            if generation
                                                .runtime_actions
                                                .send(conversation_action)
                                                .is_err()
                                            {
                                                generation.results.send_error(crate::Error::Protocol(
                                                    "InjectContextAction arrived without an active Run"
                                                        .into(),
                                                ));
                                            }
                                        }
                                        Some(
                                            pb::conversation_action::Action::CancelSubagentAction(
                                                action,
                                            ),
                                        ) => {
                                            if let Some(generation) = current.as_ref() {
                                                if let Some(id) = generation
                                                    .tool_runtime
                                                    .running_task_exec_id(&action.subagent_id)
                                                    .await
                                                {
                                                    let _ = handle.emit(&codec::abort(id));
                                                }
                                            }
                                        }
                                        Some(action) => {
                                            tracing::warn!(
                                                request_id = handle.request_id(),
                                                action = runtime_action_name(&action),
                                                "ignoring unsupported runtime ConversationAction"
                                            );
                                        }
                                        None => {
                                            if let Some(generation) = current.as_ref() {
                                                generation.results.send_error(
                                                    crate::Error::Protocol(
                                                        "runtime ConversationAction has no action"
                                                            .into(),
                                                    ),
                                                );
                                            }
                                        }
                                    },
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
        });
    }
}

#[allow(clippy::too_many_arguments)]
async fn start_generation(
    registry: &ConversationRegistry,
    handle: &TransportHandle,
    dependencies: &ConversationDependencies,
    blob_sync: &BlobSynchronizer,
    context_sync: &RequestContextSynchronizer,
    tool_runtime_factory: &CursorToolRuntime,
    current: &mut Option<RunGeneration>,
    next_generation: &mut u64,
    request: pb::AgentRunRequest,
) {
    let previous_finished = if let Some(previous) = current.take() {
        tracing::info!(
            request_id = handle.request_id(),
            previous_generation = previous.id,
            next_generation = *next_generation,
            "superseding active generation with new RunRequest"
        );
        previous.superseded.cancel();
        if let Some(run) = previous.run.lock().clone() {
            run.cancel();
        }
        for id in previous.tool_runtime.interrupt_for_run_replacement().await {
            let _ = handle.emit(&codec::abort(id));
        }
        Some(previous.finished.clone())
    } else {
        None
    };
    let (results, result_receiver) = tool_result_channel();
    let (runtime_actions, runtime_action_receiver) =
        mpsc::unbounded_channel::<pb::ConversationAction>();
    let tool_runtime = match request
        .conversation_id
        .as_deref()
        .filter(|id| !id.is_empty())
    {
        Some(conversation_id) => {
            let mcp_routes = registry
                .mcp_routes(&crate::model::ConversationId::new(conversation_id))
                .await;
            tool_runtime_factory.next_run_with_mcp_routes(mcp_routes)
        }
        None => tool_runtime_factory.next_run(),
    };
    let tools = ToolDispatcher::with_results(
        tool_runtime.clone(),
        results.clone(),
        dependencies.store.clone(),
        dependencies.web_search.clone(),
        dependencies.web_cache.clone(),
    );
    let generation = RunGeneration {
        id: *next_generation,
        request: request.clone(),
        superseded: handle.disconnect_token().child_token(),
        finished: CancellationToken::new(),
        run: Arc::new(parking_lot::Mutex::new(None)),
        results,
        runtime_actions,
        tool_runtime,
        tools,
    };
    *next_generation = next_generation.saturating_add(1);
    *current = Some(generation.clone());
    spawn_run_request(
        registry.clone(),
        handle.clone(),
        request,
        dependencies.clone(),
        blob_sync.clone(),
        context_sync.clone(),
        generation,
        previous_finished,
        result_receiver,
        runtime_action_receiver,
    );
}

async fn refresh_base_checkpoint(
    store: &crate::store::Store,
    conversation_id: &crate::model::ConversationId,
    current_base: crate::model::CheckpointId,
) -> crate::model::CheckpointId {
    let Ok(latest) = store.ensure_conversation(conversation_id).await else {
        return current_base;
    };
    if latest == current_base {
        return current_base;
    }
    if latest.0 > current_base.0 {
        return latest;
    }
    let (Ok(latest_messages), Ok(base_messages)) = (
        store.load_checkpoint_messages_shared(latest).await,
        store.load_checkpoint_messages_shared(current_base).await,
    ) else {
        return current_base;
    };
    if latest_messages.len() > base_messages.len() {
        latest
    } else {
        current_base
    }
}

fn turn_user_message_id(request: &pb::AgentRunRequest) -> Option<String> {
    let action = request.action.as_ref()?.action.as_ref()?;
    let pb::conversation_action::Action::UserMessageAction(action) = action else {
        return None;
    };
    let id = action.user_message.as_ref()?.message_id.clone();
    (!id.is_empty()).then_some(id)
}

fn finish_pending(
    handle: &TransportHandle,
    current: &Option<RunGeneration>,
    pending: Option<(u64, TransportFinish)>,
) {
    let Some((generation, finish)) = pending else {
        return;
    };
    if current
        .as_ref()
        .is_some_and(|current| current.id == generation)
    {
        finish_transport(handle, finish);
    }
}

fn finish_transport(handle: &TransportHandle, finish: TransportFinish) {
    match finish {
        TransportFinish::Success => super::finish_success(handle),
        TransportFinish::Failed(error) => {
            let _ = super::finish_failed(handle, &error);
        }
        TransportFinish::Cancelled => {
            let _ = super::finish_cancelled(handle);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_run_request(
    registry: ConversationRegistry,
    handle: TransportHandle,
    request: pb::AgentRunRequest,
    dependencies: ConversationDependencies,
    blob_sync: BlobSynchronizer,
    context_sync: RequestContextSynchronizer,
    generation: RunGeneration,
    previous_finished: Option<CancellationToken>,
    results: ToolResultReceiver,
    runtime_actions: mpsc::UnboundedReceiver<pb::ConversationAction>,
) {
    tokio::spawn(async move {
        let _finished = FinishGeneration(generation.finished.clone());
        let log_cancelled = |stage: &'static str, conversation_id: Option<&str>| {
            tracing::info!(
                request_id = handle.request_id(),
                conversation_id,
                generation = generation.id,
                stage,
                "Cursor Run cancelled before starting"
            );
        };
        if let Some(previous_finished) = previous_finished {
            tokio::select! {
                biased;
                _ = generation.superseded.cancelled() => {
                    log_cancelled("waiting_previous", None);
                    return;
                }
                _ = previous_finished.cancelled() => {}
            }
        }
        if generation.superseded.is_cancelled() {
            log_cancelled("before_prepare", None);
            return;
        }

        let mut checkpoint = CheckpointBuilder::new(
            dependencies.store.clone(),
            blob_sync.clone(),
            request.conversation_state.clone(),
        );
        let prepared = tokio::select! {
            biased;
            _ = generation.superseded.cancelled() => {
                log_cancelled("prepare", None);
                return;
            }
            prepared = compile::prepare(
                handle.request_id(),
                &request,
                compile::PrepareDependencies {
                    compiler: &dependencies.compiler,
                    store: &dependencies.store,
                    checkpoint: &checkpoint,
                    blob_sync: &blob_sync,
                    context_sync: &context_sync,
                    local_rules_dir: dependencies.local_rules_dir.as_deref(),
                    parent: handle.parent(),
                },
            ) => prepared,
        };
        let (mut prepared, context) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                if generation.superseded.is_cancelled() {
                    log_cancelled("prepare_error", None);
                    return;
                }
                let finish = if matches!(error, crate::Error::Cancelled) {
                    TransportFinish::Cancelled
                } else {
                    tracing::error!(
                        request_id = handle.request_id(),
                        %error,
                        "failed to prepare Cursor Run"
                    );
                    TransportFinish::Failed(error)
                };
                let _ = handle
                    .command(TransportCommand::RunFinished {
                        generation: generation.id,
                        finish: RunFinish::Transport(finish),
                    })
                    .await;
                return;
            }
        };
        checkpoint.configure(
            &prepared,
            &context.checkpoint_prompt,
            context.dynamic_tools.keys().cloned().collect(),
            context.turn_user.clone(),
        );
        if context.background_completion {
            let event_id = prepared
                .initial_messages
                .first()
                .and_then(|message| message.runtime_event_id.clone())
                .unwrap_or_else(|| format!("background:{}", prepared.run_id));
            let delivery = registry
                .deliver(
                    &prepared.conversation_id,
                    CompiledMessages {
                        event_id,
                        target_run_id: None,
                        messages: prepared.initial_messages.clone(),
                        delivery: MessageDelivery::InsertMessages,
                    },
                )
                .await;
            match delivery {
                CommandResult::Applied | CommandResult::Duplicate | CommandResult::StaleTarget => {
                    if matches!(delivery, CommandResult::StaleTarget) {
                        tracing::warn!(
                            conversation_id = %prepared.conversation_id,
                            run_id = %prepared.run_id,
                            "background completion hit a stale delivery target; ending turn to unblock the IDE"
                        );
                    }
                    if !generation.superseded.is_cancelled() {
                        let _ = handle.emit(&crate::cursor::protocol::events::turn_ended(None));
                        let _ = handle
                            .command(TransportCommand::RunFinished {
                                generation: generation.id,
                                finish: RunFinish::Transport(TransportFinish::Success),
                            })
                            .await;
                    }
                    return;
                }
                CommandResult::RunClosing => {
                    prepared.initial_messages.clear();
                    tokio::select! {
                        biased;
                        _ = generation.superseded.cancelled() => return,
                        _ = registry.wait_until_idle(&prepared.conversation_id) => {}
                    }
                    prepared.base_checkpoint_id = refresh_base_checkpoint(
                        &dependencies.store,
                        &prepared.conversation_id,
                        prepared.base_checkpoint_id,
                    )
                    .await;
                }
                CommandResult::RunEnded => {
                    prepared.initial_messages.clear();
                }
            }
        }
        let pending = registry.take_pending(&prepared.conversation_id).await;
        if !pending.is_empty() {
            let mut messages = pending
                .into_iter()
                .flat_map(|pending| pending.messages)
                .collect::<Vec<_>>();
            messages.extend(prepared.initial_messages);
            prepared.initial_messages = messages;
            prepared.base_checkpoint_id = refresh_base_checkpoint(
                &dependencies.store,
                &prepared.conversation_id,
                prepared.base_checkpoint_id,
            )
            .await;
        }
        if generation.superseded.is_cancelled() {
            log_cancelled("after_prepare", Some(prepared.conversation_id.as_str()));
            return;
        }

        let turn_message_id = turn_user_message_id(&request);
        if registry
            .user_stop_rejects(
                prepared.conversation_id.as_str(),
                turn_message_id.as_deref(),
            )
            .await
        {
            tracing::info!(
                request_id = handle.request_id(),
                conversation_id = %prepared.conversation_id,
                generation = generation.id,
                "Cursor Run skipped after recent user stop"
            );
            if !generation.superseded.is_cancelled() {
                let _ = handle.emit(&crate::cursor::protocol::events::turn_ended(None));
                let _ = handle
                    .command(TransportCommand::RunFinished {
                        generation: generation.id,
                        finish: RunFinish::TurnCompleted,
                    })
                    .await;
            }
            return;
        }
        if turn_message_id.is_some() {
            registry
                .clear_user_stop(prepared.conversation_id.as_str())
                .await;
        }

        let run_id = prepared.run_id.clone();
        let conversation_id = prepared.conversation_id.clone();
        let (port, core, run_handle) = crate::run::channel(run_id.clone(), 256);
        *generation.run.lock() = Some(run_handle.clone());
        if generation.superseded.is_cancelled() {
            log_cancelled("before_activate", Some(conversation_id.as_str()));
            run_handle.cancel();
            *generation.run.lock() = None;
            return;
        }
        registry
            .activate(conversation_id.clone(), run_id.clone(), run_handle.clone())
            .await;
        let cancellation = run_handle.cancellation();
        let engine = RunEngine::new(dependencies.store.clone(), dependencies.provider.clone());
        let core_run = tokio::spawn(async move { engine.run(prepared, port, cancellation).await });
        let output = ConversationOutput::new(
            handle.clone(),
            dependencies.store.clone(),
            context,
            core,
            run_handle,
            registry.clone(),
            ConversationOutputDependencies {
                superseded: generation.superseded.clone(),
                tools: generation.tools.clone(),
                results,
                runtime_actions,
                compiler: dependencies.compiler.clone(),
                blob_sync,
                checkpoint,
                tool_runtime: generation.tool_runtime.clone(),
                context_sync,
            },
        );
        let finish = match output.run().await {
            Ok(finish) => finish,
            Err(error) => {
                if generation.superseded.is_cancelled() {
                    RunFinish::Transport(TransportFinish::Cancelled)
                } else {
                    tracing::error!(
                        request_id = handle.request_id(),
                        %error,
                        "Cursor session failed"
                    );
                    RunFinish::Transport(TransportFinish::Failed(error))
                }
            }
        };
        let _ = core_run.await;
        registry.release(&conversation_id, &run_id).await;
        if !generation.superseded.is_cancelled() {
            let _ = handle
                .command(TransportCommand::RunFinished {
                    generation: generation.id,
                    finish,
                })
                .await;
        }
        // Drop the handle only after RunFinished is queued, so a CancelAction
        // still sees the finished Run instead of treating it as preparation.
        if generation
            .run
            .lock()
            .as_ref()
            .is_some_and(|run| run.run_id() == &run_id)
        {
            *generation.run.lock() = None;
        }
    });
}

fn runtime_action_name(action: &pb::conversation_action::Action) -> &'static str {
    use pb::conversation_action::Action;

    match action {
        Action::UserMessageAction(_) => "UserMessageAction",
        Action::ResumeAction(_) => "ResumeAction",
        Action::CancelAction(_) => "CancelAction",
        Action::SummarizeAction(_) => "SummarizeAction",
        Action::ShellCommandAction(_) => "ShellCommandAction",
        Action::StartPlanAction(_) => "StartPlanAction",
        Action::ExecutePlanAction(_) => "ExecutePlanAction",
        Action::AsyncAskQuestionCompletionAction(_) => "AsyncAskQuestionCompletionAction",
        Action::CancelSubagentAction(_) => "CancelSubagentAction",
        Action::BackgroundTaskCompletionAction(_) => "BackgroundTaskCompletionAction",
        Action::BackgroundShellAction(_) => "BackgroundShellAction",
        Action::BackgroundSubagentAction(_) => "BackgroundSubagentAction",
        Action::SubscriptionNotificationAction(_) => "SubscriptionNotificationAction",
        Action::GoalContinuationAction(_) => "GoalContinuationAction",
        Action::InjectContextAction(_) => "InjectContextAction",
    }
}

#[cfg(test)]
mod checkpoint_refresh_tests {
    use super::refresh_base_checkpoint;
    use crate::{
        model::{
            CanonicalMessage, ConversationId, ModelSpec, Origin, PreparedRun, PromptSpec, Role,
            RunAction, RunId, RunKind,
        },
        store::Store,
    };

    #[tokio::test]
    async fn refresh_base_checkpoint_keeps_hydrated_import_and_adopts_newer_compaction() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("store.sqlite").display()
        ))
        .await
        .unwrap();
        let conversation = ConversationId::new("conv-refresh");
        let empty = store.ensure_conversation(&conversation).await.unwrap();
        let hydrated = store
            .import_checkpoint(
                &conversation,
                &[
                    CanonicalMessage::text("u1", Role::User, Origin::User, "turn 1"),
                    CanonicalMessage::text("a1", Role::Assistant, Origin::Assistant, "reply 1"),
                    CanonicalMessage::text("u2", Role::User, Origin::User, "turn 2"),
                ],
            )
            .await
            .unwrap();

        // Unclaimed conversation: current_checkpoint_id is still empty; keep hydrated import.
        assert_eq!(
            refresh_base_checkpoint(&store, &conversation, hydrated).await,
            hydrated
        );
        assert_eq!(
            store.ensure_conversation(&conversation).await.unwrap(),
            empty
        );

        // Claim a run on the hydrated checkpoint and compact it to a single summary message.
        let run_id = RunId::new("run-compact");
        let prepared = PreparedRun {
            run_id: run_id.clone(),
            cursor_request_id: None,
            conversation_id: conversation.clone(),
            kind: RunKind::Root,
            model: ModelSpec::new("test-model"),
            prompt: PromptSpec {
                instructions: String::new(),
                tools: Vec::new(),
            },
            initial_messages: Vec::new(),
            action: RunAction::Start,
            base_checkpoint_id: hydrated,
        };
        store.claim_run(&prepared).await.unwrap();
        let compacted = store
            .replace_checkpoint(
                &conversation,
                &run_id,
                hydrated,
                &[CanonicalMessage::text(
                    "summary",
                    Role::User,
                    Origin::Runtime,
                    "<conversation_summary>\ncompact\n</conversation_summary>",
                )],
            )
            .await
            .unwrap();

        // Newer compacted checkpoint has fewer messages than hydrated, but must be adopted.
        assert_eq!(
            refresh_base_checkpoint(&store, &conversation, hydrated).await,
            compacted
        );
    }
}
