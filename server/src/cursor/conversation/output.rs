//! Projects Run events to live Cursor output and checkpoint steps.
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use base64::{engine::general_purpose::STANDARD_NO_PAD, Engine};
use prost::Message;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{
    cursor::{
        checkpoint::StepBuffer,
        checkpoint::{
            worker::{CheckpointJob, CheckpointKind, CheckpointWorker, FinalCheckpoints},
            CheckpointBuilder,
        },
        compile::{
            compile_injection, compile_request_context, compile_user_message_action,
            has_context_content, hydrate_action, merge_local_rules, CursorRunContext,
        },
        prompting::PromptCompiler,
        protocol::events,
        protocol::proto::agent::v1 as pb,
        services::{blob_sync::BlobSynchronizer, context_sync::RequestContextSynchronizer},
        tools::{
            codec, compat,
            runtime::CursorToolRuntime,
            stream::ToolCallStream,
            tool_call_result::{ToolCompletion, ToolResultReceiver},
            ToolBatchState, ToolDispatcher,
        },
    },
    model::{ConversationId, ToolCall, ToolRoundId, Usage},
    run::{CommandResult, CommitCause, RunEvent, RunFailure, RunHandle, RunOutcome, RunSession},
    store::Store,
    Error, Result,
};

use super::{CompiledMessages, ConversationRegistry, MessageDelivery, RunFinish, TransportFinish};
use crate::cursor::transport::TransportHandle;

pub struct ConversationOutput {
    handle: TransportHandle,
    store: Store,
    context: CursorRunContext,
    core: RunSession,
    run: RunHandle,
    registry: ConversationRegistry,
    tools: ToolDispatcher,
    results: ToolResultReceiver,
    checkpoint: CheckpointBuilder,
    tool_runtime: CursorToolRuntime,
    runtime_actions: mpsc::UnboundedReceiver<pb::ConversationAction>,
    compiler: PromptCompiler,
    blob_sync: BlobSynchronizer,
    context_sync: RequestContextSynchronizer,
    injection_ids: HashSet<String>,
    pending_injections: HashMap<String, PendingInjection>,
    superseded: CancellationToken,
}

struct PendingInjection {
    user_message: Option<pb::UserMessage>,
}

struct InjectionState<'a> {
    active_round: Option<&'a ToolRoundId>,
    active_tool_calls: &'a HashSet<String>,
    completions: &'a HashMap<String, ToolCompletion>,
    interrupted_rounds: &'a mut HashSet<ToolRoundId>,
    interrupted_tool_calls: &'a mut HashSet<String>,
}

pub(crate) struct ConversationOutputDependencies {
    pub superseded: CancellationToken,
    pub tools: ToolDispatcher,
    pub results: ToolResultReceiver,
    pub checkpoint: CheckpointBuilder,
    pub tool_runtime: CursorToolRuntime,
    pub runtime_actions: mpsc::UnboundedReceiver<pb::ConversationAction>,
    pub compiler: PromptCompiler,
    pub blob_sync: BlobSynchronizer,
    pub context_sync: RequestContextSynchronizer,
}

impl ConversationOutput {
    pub(crate) fn new(
        handle: TransportHandle,
        store: Store,
        context: CursorRunContext,
        core: RunSession,
        run: RunHandle,
        registry: ConversationRegistry,
        runtime: ConversationOutputDependencies,
    ) -> Self {
        Self {
            handle,
            store,
            context,
            core,
            run,
            registry,
            tools: runtime.tools,
            results: runtime.results,
            checkpoint: runtime.checkpoint,
            tool_runtime: runtime.tool_runtime,
            runtime_actions: runtime.runtime_actions,
            compiler: runtime.compiler,
            blob_sync: runtime.blob_sync,
            context_sync: runtime.context_sync,
            injection_ids: HashSet::new(),
            pending_injections: HashMap::new(),
            superseded: runtime.superseded,
        }
    }

    pub async fn run(mut self) -> Result<RunFinish> {
        let cancellation = self.run.cancellation();
        let superseded = self.superseded.clone();
        let result = tokio::select! {
            biased;
            _ = superseded.cancelled() => {
                tracing::info!(
                    request_id = self.handle.request_id(),
                    conversation_id = self.context.exec.conversation_id,
                    run_id = %self.run.run_id(),
                    "ConversationOutput stopping because generation was superseded or disconnected"
                );
                Ok(RunFinish::Transport(TransportFinish::Cancelled))
            }
            _ = cancellation.cancelled() => {
                tracing::info!(
                    request_id = self.handle.request_id(),
                    conversation_id = self.context.exec.conversation_id,
                    run_id = %self.run.run_id(),
                    "ConversationOutput stopping because Run was cancelled"
                );
                Ok(RunFinish::Transport(TransportFinish::Cancelled))
            }
            result = self.run_inner() => match result {
                Err(Error::Cancelled) => {
                    tracing::info!(
                        request_id = self.handle.request_id(),
                        conversation_id = self.context.exec.conversation_id,
                        run_id = %self.run.run_id(),
                        "ConversationOutput inner loop cancelled"
                    );
                    Ok(RunFinish::Transport(TransportFinish::Cancelled))
                }
                Err(error) => {
                    tracing::warn!(
                        request_id = self.handle.request_id(),
                        conversation_id = self.context.exec.conversation_id,
                        run_id = %self.run.run_id(),
                        %error,
                        "ConversationOutput inner loop exited with error"
                    );
                    Err(error)
                }
                result => result,
            },
        };
        if self.superseded.is_cancelled()
            || matches!(
                &result,
                Ok(RunFinish::Transport(TransportFinish::Cancelled))
            )
        {
            self.run.cancel();
            self.abort_execs().await;
        }
        if let Err(error) = &result {
            if !self.superseded.is_cancelled() {
                self.abort_execs().await;
                let (category, summary) = match error {
                    Error::Provider(_) | Error::ProviderResponse { .. } | Error::Http(_) => {
                        ("provider", error.to_string())
                    }
                    Error::Store(_) | Error::Database(_) | Error::Migration(_) => {
                        ("store", error.to_string())
                    }
                    _ => (
                        "protocol",
                        match error {
                            Error::Protocol(message) => message.clone(),
                            _ => error.to_string(),
                        },
                    ),
                };
                let _ = self
                    .store
                    .finish_run(
                        self.run.run_id(),
                        crate::store::RunStatus::Failed,
                        None,
                        Some((category, summary.as_str())),
                    )
                    .await;
                self.run.cancel();
            }
        }
        result
    }

    async fn run_inner(&mut self) -> Result<RunFinish> {
        if self.context.compacting {
            self.handle.emit(&events::summary_started())?;
        }
        let mut worker = CheckpointWorker::spawn(
            self.store.clone(),
            self.checkpoint.clone(),
            self.handle.clone(),
            self.context.mode,
        );
        let mut checkpoint_worker_open = true;
        let mut calls = BTreeMap::<usize, ToolCall>::new();
        let mut streams = BTreeMap::<usize, ToolCallStream>::new();
        let mut completions = HashMap::<String, ToolCompletion>::new();
        let mut completed = HashSet::<String>::new();
        let mut completed_round = None::<ToolRoundId>;
        let mut response_text = String::new();
        let mut response_thinking = String::new();
        let mut thinking_emitted = false;
        let mut active_round = None::<ToolRoundId>;
        let mut active_tool_calls = HashSet::<String>::new();
        let mut interrupted_rounds = HashSet::<ToolRoundId>::new();
        let mut interrupted_tool_calls = HashSet::<String>::new();
        let mut final_checkpoint = None::<FinalCheckpoints>;
        let mut compaction_checkpoint = None::<pb::ConversationStateStructure>;
        let mut turn_usage = None::<Usage>;
        let mut context_tokens = None::<u64>;
        let mut ready = VecDeque::new();
        let mut presentation = StepBuffer::default();

        loop {
            if self.superseded.is_cancelled() {
                return Ok(RunFinish::Transport(TransportFinish::Cancelled));
            }
            let input = if let Ok(action) = self.runtime_actions.try_recv() {
                Input::RuntimeAction(Some(Box::new(action)))
            } else if let Some(completion) = ready.pop_front() {
                Input::Completion(completion)
            } else {
                tokio::select! {
                    biased;
                    _ = self.superseded.cancelled() => {
                        return Ok(RunFinish::Transport(TransportFinish::Cancelled));
                    }
                    action = self.runtime_actions.recv() => Input::RuntimeAction(action.map(Box::new)),
                    event = self.core.events.recv() => Input::Event(event),
                    completion = self.results.recv() => Input::CompletionResult(completion),
                    failure = worker.failures.recv(), if checkpoint_worker_open => Input::CheckpointFailure(failure),
                }
            };
            match input {
                Input::CheckpointFailure(Some(error)) => return Err(error),
                Input::CheckpointFailure(None) => {
                    checkpoint_worker_open = false;
                }
                Input::Completion(completion) => {
                    if let Some(completion) = self
                        .forward_completion(completion, &mut completions, &interrupted_tool_calls)
                        .await?
                    {
                        ready.push_back(completion);
                    }
                }
                Input::CompletionResult(Some(result)) => {
                    if let Some(completion) = self
                        .forward_completion(result?, &mut completions, &interrupted_tool_calls)
                        .await?
                    {
                        ready.push_back(completion);
                    }
                }
                Input::CompletionResult(None) => {
                    return Err(Error::Protocol("tool result channel closed".into()));
                }
                Input::RuntimeAction(Some(action)) => {
                    let inject = matches!(
                        action.action,
                        Some(pb::conversation_action::Action::InjectContextAction(_))
                    );
                    let user = matches!(
                        action.action,
                        Some(pb::conversation_action::Action::UserMessageAction(_))
                    );
                    if inject {
                        self.forward_injection(
                            *action,
                            active_round.as_ref(),
                            &active_tool_calls,
                            &completions,
                            &mut interrupted_rounds,
                            &mut interrupted_tool_calls,
                        )
                        .await?;
                    } else if user {
                        self.forward_user_message(
                            *action,
                            active_round.as_ref(),
                            &active_tool_calls,
                            &completions,
                            &mut interrupted_rounds,
                            &mut interrupted_tool_calls,
                        )
                        .await?;
                    } else {
                        return Err(Error::Protocol(
                            "unsupported runtime ConversationAction".into(),
                        ));
                    }
                }
                Input::RuntimeAction(None) => {
                    return Err(Error::Protocol("runtime action channel closed".into()));
                }
                Input::Event(None) => {
                    return Err(Error::Protocol("core event channel closed".into()));
                }
                Input::Event(Some(event)) => match event {
                    RunEvent::AutoCompactionStarted => {
                        self.handle.emit(&events::summary_started())?;
                    }
                    RunEvent::AutoCompactionCompleted => {
                        self.handle.emit(&events::summary_completed())?;
                    }
                    RunEvent::CycleInterrupted => {
                        response_text.clear();
                        response_thinking.clear();
                        thinking_emitted = false;
                        calls.clear();
                        streams.clear();
                        presentation.discard_model_output();
                    }
                    RunEvent::ModelAttemptFailed { attempt, message } => {
                        tracing::debug!(
                            run_id = %self.run.run_id(),
                            attempt,
                            %message,
                            "clearing partial cursor tool presentation for model retry"
                        );
                        presentation.finish_model_attempt();
                        for call in calls.values_mut() {
                            if call.arguments.is_null() {
                                call.arguments = serde_json::from_str(&call.arguments_text)
                                    .unwrap_or_else(|_| serde_json::json!({}));
                            }
                            let completion = compat::failure_with_message(
                                call,
                                format!("Model attempt failed before tool completion: {message}"),
                            );
                            self.handle
                                .emit(&codec::tool_completed(call, &completion))?;
                            presentation.tool_completed(&completion);
                        }
                        response_text.clear();
                        response_thinking.clear();
                        thinking_emitted = false;
                        calls.clear();
                        streams.clear();
                    }
                    RunEvent::TextStart => {}
                    RunEvent::TextEnd => {
                        if !self.context.compacting {
                            presentation.finish_text();
                        }
                    }
                    RunEvent::TextDelta(delta) => {
                        response_text.push_str(&delta);
                        if self.context.compacting {
                            self.handle.emit(&events::summary_delta(delta))?;
                        } else {
                            presentation.text_delta(&delta);
                            self.emit_model_event(
                                crate::provider::ModelEvent::TextDelta(delta),
                                "",
                            )?;
                        }
                    }
                    RunEvent::ThinkingStart => {
                        thinking_emitted = false;
                    }
                    RunEvent::ThinkingDelta(delta) => {
                        response_thinking.push_str(&delta);
                        if !self.context.compacting && !delta.is_empty() {
                            thinking_emitted = true;
                            presentation.thinking_delta(&delta);
                            self.emit_model_event(
                                crate::provider::ModelEvent::ThinkingDelta(delta),
                                "",
                            )?;
                        }
                    }
                    RunEvent::ThinkingEnd { duration } => {
                        let emitted = std::mem::take(&mut thinking_emitted);
                        if !self.context.compacting && emitted {
                            presentation.finish_thinking(duration);
                            self.handle.emit(&events::thinking_completed(duration))?;
                        }
                    }
                    RunEvent::ToolCallStart {
                        index,
                        call_id,
                        name,
                        model_call_id,
                    } => {
                        let call = ToolCall {
                            index,
                            call_id: call_id.clone(),
                            model_call_id: model_call_id.clone(),
                            name: name.clone(),
                            arguments_text: String::new(),
                            arguments: serde_json::Value::Null,
                            argument_error: None,
                        };
                        self.emit_model_event(
                            crate::provider::ModelEvent::ToolCallStart {
                                index,
                                call_id,
                                name: name.clone(),
                            },
                            &model_call_id,
                        )?;
                        streams.insert(
                            index,
                            ToolCallStream::new(&name, self.context.dynamic_tools.get(&name)),
                        );
                        calls.insert(index, call);
                    }
                    RunEvent::ToolCallArgumentsDelta { index, delta } => {
                        let call = calls.get_mut(&index).ok_or_else(|| {
                            Error::Protocol(format!("unknown streaming tool index: {index}"))
                        })?;
                        call.arguments_text.push_str(&delta);
                        let stream = streams.get_mut(&index).ok_or_else(|| {
                            Error::Protocol(format!("missing Cursor tool stream: {index}"))
                        })?;
                        match stream.arguments_delta(call, &delta) {
                            Ok(messages) => {
                                for message in messages {
                                    self.handle.emit(&message)?;
                                }
                            }
                            Err(Error::Protocol(message)) => {
                                tracing::warn!(
                                    call_id = %call.call_id,
                                    %message,
                                    "ignoring invalid streaming tool arguments until completion"
                                );
                            }
                            Err(Error::Json(error)) => {
                                tracing::warn!(
                                    call_id = %call.call_id,
                                    %error,
                                    "ignoring invalid streaming tool arguments until completion"
                                );
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    RunEvent::ToolCallEnd { index } => {
                        let call = calls.get_mut(&index).ok_or_else(|| {
                            Error::Protocol(format!("unknown completed tool index: {index}"))
                        })?;
                        // A tool call with no arguments streams no argument text.
                        // Treat empty text as an empty object, matching the model
                        // cycle, instead of failing the run on `from_str("")`.
                        call.arguments = if call.arguments_text.trim().is_empty() {
                            serde_json::json!({})
                        } else {
                            serde_json::from_str(&call.arguments_text)
                                .unwrap_or_else(|_| serde_json::json!({}))
                        };
                    }
                    RunEvent::UsageSnapshot(usage) => {
                        if !self.context.compacting {
                            if let Some(output_tokens) = usage.output_tokens {
                                self.handle.emit(&events::token_delta(output_tokens))?;
                            }
                            context_tokens = usage.context_input_tokens;
                        }
                    }
                    RunEvent::Usage(usage) => {
                        if !self.context.compacting {
                            if let Some(output_tokens) = usage.output_tokens {
                                self.handle.emit(&events::token_delta(output_tokens))?;
                            }
                        }
                        if !self.context.compacting {
                            context_tokens = usage.context_input_tokens;
                        }
                        match &mut turn_usage {
                            Some(total) => *total += usage,
                            None => turn_usage = Some(usage),
                        }
                    }
                    RunEvent::ExecuteToolRound {
                        round_id,
                        calls: round_calls,
                    } => {
                        // `completed` exists so that replaying ExecuteToolRound for a round
                        // does not dispatch a call this round already committed. Tool call ids
                        // are only unique *within* a round -- the schema says as much with
                        // `UNIQUE (round_id, call_id)` -- so an id retained from an earlier
                        // round would make start_batch skip a fresh call, and tool_round wait
                        // forever for a result nothing will ever produce.
                        if completed_round.as_ref() != Some(&round_id) {
                            completed.clear();
                            completed_round = Some(round_id.clone());
                        }
                        active_round = Some(round_id.clone());
                        active_tool_calls = round_calls
                            .iter()
                            .map(|call| call.call_id.clone())
                            .collect();
                        // Runtime actions are deliberately prioritized over core events. An
                        // injection can therefore be observed before the already-queued
                        // ToolRoundStarted event reaches this session. In that case the
                        // accepted injection is still pending delivery and this round must be
                        // detached without starting any root tools.
                        if interrupted_rounds.contains(&round_id)
                            || !self.pending_injections.is_empty()
                        {
                            interrupted_rounds.insert(round_id.clone());
                            interrupted_tool_calls.extend(active_tool_calls.iter().cloned());
                            continue;
                        }
                        for dispatched in self
                            .tools
                            .start_batch(
                                &round_calls,
                                ToolBatchState {
                                    completed: &completed,
                                    started: &HashSet::new(),
                                    response_text: &response_text,
                                    response_thinking: &response_thinking,
                                },
                                &self
                                    .store
                                    .load_current_messages(&crate::model::ConversationId::new(
                                        &self.context.exec.conversation_id,
                                    ))
                                    .await?,
                                &self.context.dynamic_tools,
                                &self.context.exec,
                            )
                            .await?
                        {
                            for message in dispatched.messages {
                                self.handle.emit(&message)?;
                            }
                            if let Some(completion) = dispatched.completion {
                                ready.push_back(completion);
                            }
                        }
                        response_text.clear();
                        response_thinking.clear();
                        thinking_emitted = false;
                        calls.clear();
                        streams.clear();
                    }
                    RunEvent::MessagesCommitted(state) => {
                        if matches!(&state.cause, CommitCause::RuntimeEvent { .. }) {
                            response_text.clear();
                            response_thinking.clear();
                            thinking_emitted = false;
                            calls.clear();
                            streams.clear();
                        }
                        if let CommitCause::RuntimeEvent { event_id } = &state.cause {
                            // Injections key `pending_injections` by their raw
                            // injection id and commit under `inject-context:{id}`,
                            // while runtime user messages key it by (and commit
                            // under) the full `user-message:{id}` event id. Strip
                            // the injection prefix when present and otherwise use
                            // the event id verbatim so both are cleared and emit
                            // their delivered/appended events.
                            let injection_id = event_id
                                .strip_prefix("inject-context:")
                                .unwrap_or(event_id.as_str());
                            if let Some(pending) = self.pending_injections.remove(injection_id) {
                                let delivered_at_ms = crate::cursor::tools::runtime::now_ms()
                                    .min(i64::MAX as u64)
                                    as i64;
                                self.handle.emit(&events::context_injection_delivered(
                                    injection_id.to_owned(),
                                    injection_id.to_owned(),
                                    delivered_at_ms,
                                ))?;
                                if let Some(user_message) = pending.user_message {
                                    self.handle
                                        .emit(&events::user_message_appended(user_message))?;
                                }
                            }
                        }
                        if let CommitCause::ToolRoundStarted(round_id) = &state.cause {
                            active_round = Some(round_id.clone());
                        }
                        let mut tool_round_settled = false;
                        if let CommitCause::ToolResult {
                            call_id,
                            interrupted,
                            settled,
                        } = &state.cause
                        {
                            if !interrupted {
                                let snapshot = self
                                    .store
                                    .tool_round(active_round.as_ref().ok_or_else(|| {
                                        Error::Protocol("tool commit has no active round".into())
                                    })?)
                                    .await?
                                    .ok_or_else(|| {
                                        Error::Store("active tool round disappeared".into())
                                    })?;
                                let call = snapshot
                                    .calls
                                    .iter()
                                    .find(|call| call.call_id == *call_id)
                                    .ok_or_else(|| {
                                        Error::Protocol(format!(
                                            "committed call is absent from tool round: {call_id}"
                                        ))
                                    })?;
                                let completion = completions.remove(call_id).ok_or_else(|| {
                                    Error::Protocol(format!(
                                        "core committed a tool result without typed Cursor state: {call_id}"
                                    ))
                                })?;
                                self.handle
                                    .emit(&codec::tool_completed(call, &completion))?;
                                presentation.tool_completed(&completion);
                            }
                            completed.insert(call_id.clone());
                            tool_round_settled = *settled;
                        }
                        let final_turn = state.cause == CommitCause::FinalTurn;
                        if let CommitCause::Compaction { summary } = &state.cause {
                            if !state.barrier.is_required() {
                                return Err(Error::Protocol(
                                    "compaction state has no completion barrier".into(),
                                ));
                            }
                            let (sender, receiver) = oneshot::channel();
                            worker
                                .jobs
                                .send(CheckpointJob {
                                    kind: CheckpointKind::Compaction {
                                        checkpoint_id: state.checkpoint_id,
                                        summary: summary.clone(),
                                        result: sender,
                                    },
                                    presentation: presentation.take(),
                                    context_tokens: None,
                                    ready: None,
                                })
                                .await
                                .map_err(|_| Error::Protocol("checkpoint worker closed".into()))?;
                            let result = receiver
                                .await
                                .map_err(|_| pending_checkpoint_error(&mut worker.failures))?;
                            state.barrier.complete(result.as_ref().map(|_| ()));
                            let checkpoint = result?;
                            context_tokens = checkpoint_context_tokens(&checkpoint);
                            compaction_checkpoint = Some(checkpoint);
                            continue;
                        }
                        if final_turn {
                            if !state.barrier.is_required() {
                                return Err(Error::Protocol(
                                    "final state has no completion barrier".into(),
                                ));
                            }
                            let (sender, receiver) = oneshot::channel();
                            worker
                                .jobs
                                .send(CheckpointJob {
                                    kind: CheckpointKind::Final {
                                        checkpoint_id: state.checkpoint_id,
                                        result: sender,
                                    },
                                    presentation: presentation.take(),
                                    context_tokens,
                                    ready: None,
                                })
                                .await
                                .map_err(|_| Error::Protocol("checkpoint worker closed".into()))?;
                            let result = receiver
                                .await
                                .map_err(|_| pending_checkpoint_error(&mut worker.failures))?;
                            state.barrier.complete(result.as_ref().map(|_| ()));
                            final_checkpoint = Some(result?);
                        } else if let CommitCause::ToolRoundStarted(round_id) = &state.cause {
                            worker
                                .jobs
                                .send(CheckpointJob {
                                    kind: CheckpointKind::ToolStarted {
                                        round_id: round_id.clone(),
                                        stable_checkpoint_id: state.checkpoint_id,
                                    },
                                    presentation: presentation.take(),
                                    context_tokens,
                                    ready: None,
                                })
                                .await
                                .map_err(|_| Error::Protocol("checkpoint worker closed".into()))?;
                        } else if tool_round_settled {
                            if !state.barrier.is_required() {
                                return Err(Error::Protocol(
                                    "settled tool round has no completion barrier".into(),
                                ));
                            }
                            let (ready, published) = oneshot::channel();
                            worker
                                .jobs
                                .send(CheckpointJob {
                                    kind: CheckpointKind::ToolSettled(state.checkpoint_id),
                                    presentation: presentation.take(),
                                    context_tokens,
                                    ready: Some(ready),
                                })
                                .await
                                .map_err(|_| Error::Protocol("checkpoint worker closed".into()))?;
                            let result = published
                                .await
                                .map_err(|_| pending_checkpoint_error(&mut worker.failures))?;
                            state.barrier.complete(result.as_ref().copied());
                            result?;
                            if let Some(round_id) = active_round.take() {
                                interrupted_rounds.remove(&round_id);
                            }
                            active_tool_calls.clear();
                            self.tool_runtime.clear_completed().await;
                        } else if !matches!(&state.cause, CommitCause::ToolResult { .. })
                            && active_round.is_some()
                        {
                            let round_id = active_round.clone().ok_or_else(|| {
                                Error::Protocol("active tool round disappeared".into())
                            })?;
                            worker
                                .jobs
                                .send(CheckpointJob {
                                    kind: CheckpointKind::ToolStarted {
                                        round_id,
                                        stable_checkpoint_id: state.checkpoint_id,
                                    },
                                    presentation: presentation.take(),
                                    context_tokens,
                                    ready: None,
                                })
                                .await
                                .map_err(|_| Error::Protocol("checkpoint worker closed".into()))?;
                        } else if !matches!(&state.cause, CommitCause::ToolResult { .. }) {
                            let requires_ready = state.barrier.is_required();
                            let (ready, published) = oneshot::channel();
                            worker
                                .jobs
                                .send(CheckpointJob {
                                    kind: CheckpointKind::Settled(state.checkpoint_id),
                                    presentation: presentation.take(),
                                    context_tokens,
                                    ready: requires_ready.then_some(ready),
                                })
                                .await
                                .map_err(|_| Error::Protocol("checkpoint worker closed".into()))?;
                            if requires_ready {
                                let result = published
                                    .await
                                    .map_err(|_| pending_checkpoint_error(&mut worker.failures))?;
                                state.barrier.complete(result.as_ref().copied());
                                result?;
                            }
                        }
                    }
                    RunEvent::Ended(outcome) => {
                        if self.superseded.is_cancelled() {
                            return Ok(RunFinish::Transport(TransportFinish::Cancelled));
                        }
                        return match outcome {
                            RunOutcome::Completed => {
                                if self.context.compacting {
                                    let checkpoint =
                                        compaction_checkpoint.take().ok_or_else(|| {
                                            Error::Protocol(
                                                "Completed compaction without checkpoint".into(),
                                            )
                                        })?;
                                    self.handle.emit(&events::summary_completed())?;
                                    self.handle.emit(&events::turn_ended(turn_usage))?;
                                    for _ in 0..3 {
                                        self.checkpoint.publish(&self.handle, &checkpoint).await?;
                                    }
                                    return Ok(RunFinish::TurnCompleted);
                                }
                                let checkpoints = final_checkpoint.take().ok_or_else(|| {
                                    Error::Protocol("Completed without final state".into())
                                })?;
                                self.handle.emit(&events::turn_ended(turn_usage))?;
                                self.checkpoint
                                    .publish(&self.handle, &checkpoints.staged)
                                    .await?;
                                self.checkpoint
                                    .publish(&self.handle, &checkpoints.settled)
                                    .await?;
                                self.handle.emit(&pb::AgentServerMessage {
                                    ttft_breakdown: None,
                                    message: Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(checkpoints.settled)),
                                })?;
                                Ok(RunFinish::TurnCompleted)
                            }
                            RunOutcome::Cancelled => {
                                Ok(RunFinish::Transport(TransportFinish::Cancelled))
                            }
                            RunOutcome::Failed(failure) => {
                                worker.abort();
                                self.abort_execs().await;
                                Ok(RunFinish::Transport(TransportFinish::Failed(cursor_error(
                                    failure,
                                ))))
                            }
                        };
                    }
                },
            }
        }
    }

    async fn abort_execs(&self) {
        for id in self.tool_runtime.drain_running().await {
            let _ = self.handle.emit(&codec::abort(id));
        }
    }

    async fn forward_completion(
        &self,
        mut completion: ToolCompletion,
        completions: &mut HashMap<String, ToolCompletion>,
        interrupted_tool_calls: &HashSet<String>,
    ) -> Result<Option<ToolCompletion>> {
        if interrupted_tool_calls.contains(&completion.result().call_id) {
            return Ok(None);
        }
        if let Some(image) = completion.take_read_image() {
            let blob_id = self.store.put_blob(&image.data, &[]).await?;
            completion.persist_read_image(&blob_id, &image)?;
        }
        let result = completion.result();
        if result.call_id.is_empty() {
            return Err(Error::Protocol("tool result call_id is empty".into()));
        }
        if completions.contains_key(&result.call_id) {
            return Err(Error::Protocol(format!(
                "duplicate tool result call_id: {}",
                result.call_id
            )));
        }
        if !accept_tool_completion(
            self.run.tool_result(result.clone()).await,
            &self.context.request_id,
            self.run.run_id().as_str(),
            &result.call_id,
        )? {
            return Ok(None);
        }
        completions.insert(result.call_id.clone(), completion.clone());
        let Some(dispatched) = self.tools.continue_after(&result.call_id).await? else {
            return Ok(None);
        };
        for message in dispatched.messages {
            self.handle.emit(&message)?;
        }
        Ok(dispatched.completion)
    }

    async fn forward_user_message(
        &mut self,
        mut action: pb::ConversationAction,
        active_round: Option<&ToolRoundId>,
        active_tool_calls: &HashSet<String>,
        completions: &HashMap<String, ToolCompletion>,
        interrupted_rounds: &mut HashSet<ToolRoundId>,
        interrupted_tool_calls: &mut HashSet<String>,
    ) -> Result<()> {
        let request_context = self.hydrate_runtime_context(&action).await?;
        let Some(pb::conversation_action::Action::UserMessageAction(mut typed)) =
            action.action.take()
        else {
            return Err(Error::Protocol(
                "runtime user message action is missing".into(),
            ));
        };
        let user_message = typed.user_message.clone().ok_or_else(|| {
            Error::Protocol("Cursor user message action has no UserMessage".into())
        })?;
        let injection_id = format!("user-message:{}", user_message.message_id);
        if self.injection_ids.contains(&injection_id) {
            return Ok(());
        }
        typed.request_context = Some(request_context.clone());
        let runtime = compile_user_message_action(
            &typed,
            self.context.runtime_mode,
            &self.compiler,
            &self.blob_sync,
        )
        .await?;
        let messages = self.with_context_update(request_context, runtime)?;
        self.queue_injection(
            injection_id,
            Some(user_message),
            messages,
            InjectionState {
                active_round,
                active_tool_calls,
                completions,
                interrupted_rounds,
                interrupted_tool_calls,
            },
        )
        .await
    }

    async fn forward_injection(
        &mut self,
        mut action: pb::ConversationAction,
        active_round: Option<&ToolRoundId>,
        active_tool_calls: &HashSet<String>,
        completions: &HashMap<String, ToolCompletion>,
        interrupted_rounds: &mut HashSet<ToolRoundId>,
        interrupted_tool_calls: &mut HashSet<String>,
    ) -> Result<()> {
        let Some(pb::conversation_action::Action::InjectContextAction(typed)) =
            action.action.as_ref()
        else {
            return Err(Error::Protocol(
                "runtime inject context action is missing".into(),
            ));
        };
        if typed.injection_id.is_empty() {
            return Err(Error::Protocol(
                "InjectContextAction has no injection_id".into(),
            ));
        }
        if self.injection_ids.contains(&typed.injection_id) {
            return Ok(());
        }
        if typed.expected_run_id != self.context.request_id {
            let reason = format!(
                "InjectContextAction expected run {}, active run is {}",
                typed.expected_run_id, self.context.request_id
            );
            self.handle.emit(&events::context_injection_rejected(
                typed.injection_id.clone(),
                reason,
            ))?;
            self.injection_ids.insert(typed.injection_id.clone());
            return Ok(());
        }
        let request_context = self.hydrate_runtime_context(&action).await?;
        let Some(pb::conversation_action::Action::InjectContextAction(mut typed)) =
            action.action.take()
        else {
            return Err(Error::Protocol(
                "runtime inject context action is missing".into(),
            ));
        };
        let user_message = match typed.payload.as_ref() {
            Some(pb::inject_context_action::Payload::UserContext(context)) => {
                context.user_message.clone()
            }
            _ => None,
        };
        let injection_id = typed.injection_id.clone();
        if let Some(pb::inject_context_action::Payload::UserContext(context)) =
            typed.payload.as_mut()
        {
            context.request_context = Some(request_context.clone());
        }
        let runtime = compile_injection(
            &typed,
            self.context.runtime_mode,
            &self.compiler,
            &self.blob_sync,
        )
        .await?;
        let messages = self.with_context_update(request_context, runtime)?;
        self.queue_injection(
            injection_id,
            user_message,
            messages,
            InjectionState {
                active_round,
                active_tool_calls,
                completions,
                interrupted_rounds,
                interrupted_tool_calls,
            },
        )
        .await
    }

    async fn hydrate_runtime_context(
        &self,
        action: &pb::ConversationAction,
    ) -> Result<pb::RequestContext> {
        let mut request_context = hydrate_action(
            action,
            &self.context.exec.conversation_id,
            &self.context_sync,
        )
        .await?;
        if let Some(rules_dir) = self.registry.dependencies().local_rules_dir.as_deref() {
            if self.context.latest_request_context.is_none()
                || has_context_content(&request_context)
            {
                merge_local_rules(&mut request_context, rules_dir);
            }
        }
        Ok(request_context)
    }

    fn with_context_update(
        &mut self,
        request_context: pb::RequestContext,
        runtime: crate::model::CanonicalMessage,
    ) -> Result<Vec<crate::model::CanonicalMessage>> {
        let event_id = runtime
            .runtime_event_id
            .as_deref()
            .ok_or_else(|| Error::Protocol("runtime message has no event identity".into()))?;
        let context_message = compile_request_context(
            event_id,
            &request_context,
            self.context.latest_request_context.as_ref(),
        )?;
        if let Some(context_message) = context_message.as_ref() {
            self.context.latest_request_context = Some(context_message.clone());
        }
        Ok(context_message
            .into_iter()
            .chain(std::iter::once(runtime))
            .collect())
    }

    async fn queue_injection(
        &mut self,
        injection_id: String,
        user_message: Option<pb::UserMessage>,
        messages: Vec<crate::model::CanonicalMessage>,
        state: InjectionState<'_>,
    ) -> Result<()> {
        self.injection_ids.insert(injection_id.clone());
        self.pending_injections
            .insert(injection_id.clone(), PendingInjection { user_message });
        self.handle
            .emit(&events::context_injection_queued(injection_id.clone()))?;
        state.interrupted_tool_calls.extend(
            state
                .active_tool_calls
                .iter()
                .filter(|call_id| !state.completions.contains_key(*call_id))
                .cloned(),
        );
        if let Some(round_id) = state.active_round {
            state.interrupted_rounds.insert(round_id.clone());
        }
        self.interrupt_execs().await;
        let event_id = messages
            .last()
            .and_then(|message| message.runtime_event_id.clone())
            .ok_or_else(|| Error::Protocol("runtime message has no event identity".into()))?;
        let registry = self.registry.clone();
        let conversation_id = ConversationId::new(&self.context.exec.conversation_id);
        tokio::spawn(async move {
            let _ = registry
                .deliver(
                    &conversation_id,
                    CompiledMessages {
                        event_id,
                        target_run_id: None,
                        messages,
                        delivery: MessageDelivery::BreakMessages,
                    },
                )
                .await;
        });
        Ok(())
    }

    async fn interrupt_execs(&self) {
        for id in self.tools.interrupt_for_message().await {
            let _ = self.handle.emit(&codec::abort(id));
        }
    }

    fn emit_model_event(
        &self,
        event: crate::provider::ModelEvent,
        model_call_id: &str,
    ) -> Result<()> {
        if let Some(message) =
            events::response_event(&event, model_call_id, &self.context.dynamic_tools)?
        {
            self.handle.emit(&message)?;
        }
        Ok(())
    }
}

enum Input {
    Event(Option<RunEvent>),
    Completion(ToolCompletion),
    CompletionResult(Option<Result<ToolCompletion>>),
    RuntimeAction(Option<Box<pb::ConversationAction>>),
    CheckpointFailure(Option<Error>),
}

fn cursor_error(failure: RunFailure) -> Error {
    match failure {
        RunFailure::Protocol(message) => Error::Protocol(message),
        RunFailure::Provider(message) => Error::Provider(message),
        RunFailure::Store(message) => Error::Store(message),
        RunFailure::Client(message) => Error::Protocol(message),
    }
}

fn accept_tool_completion(
    delivery: CommandResult,
    request_id: &str,
    run_id: &str,
    call_id: &str,
) -> Result<bool> {
    match delivery {
        CommandResult::Applied | CommandResult::Duplicate => Ok(true),
        CommandResult::RunClosing | CommandResult::RunEnded => {
            tracing::warn!(
                request_id,
                run_id,
                call_id,
                ?delivery,
                "ignoring ToolCompletion delivered after Run stopped accepting results"
            );
            Ok(false)
        }
        CommandResult::StaleTarget => Err(Error::RunNotFound(request_id.into())),
    }
}

fn pending_checkpoint_error(failures: &mut mpsc::Receiver<Error>) -> Error {
    match failures.try_recv() {
        Ok(error) => error,
        Err(_) => Error::Protocol("checkpoint worker stopped".into()),
    }
}

pub(crate) fn finish_success(handle: &TransportHandle) {
    handle.emit_frame(crate::cursor::protocol::connect::encode_end_stream());
    handle.close_output();
}

pub(crate) fn finish_failed(handle: &TransportHandle, error: &Error) -> Result<()> {
    use crate::cursor::protocol::connect::{
        encode_end_stream, encode_error_end_stream, ConnectCode, ConnectErrorDetail,
        ConnectStreamError,
    };
    use crate::cursor::protocol::proto::aiserver::v1 as ai;

    let plain = |code, message| ConnectStreamError {
        code,
        message,
        details: Vec::new(),
    };
    let stream_error = match error {
        Error::Provider(_) | Error::ProviderResponse { .. } | Error::Http(_) => {
            // The run already rejected recovery or exhausted retries; client retries may duplicate visible output.
            let detail = ai::ErrorDetails {
                error: ai::error_details::Error::ProviderError as i32,
                details: Some(ai::CustomErrorDetails {
                    title: "Provider Error".into(),
                    detail: error.to_string(),
                    allow_command_links_potentially_unsafe_please_only_use_for_handwritten_trusted_markdown: Some(true),
                    is_retryable: Some(false),
                    show_request_id: Some(true),
                    should_show_immediate_error: Some(true),
                }),
                is_expected: Some(true),
            };
            ConnectStreamError {
                code: ConnectCode::Unavailable,
                message: error.to_string(),
                details: vec![ConnectErrorDetail {
                    type_name: "aiserver.v1.ErrorDetails".into(),
                    value: STANDARD_NO_PAD.encode(detail.encode_to_vec()),
                }],
            }
        }
        Error::Protocol(message) => plain(ConnectCode::InvalidArgument, message.clone()),
        Error::Decode(_) | Error::Json(_) => plain(ConnectCode::InvalidArgument, error.to_string()),
        Error::RunNotFound(_) => plain(ConnectCode::NotFound, error.to_string()),
        Error::Cancelled => plain(ConnectCode::Canceled, error.to_string()),
        _ => plain(ConnectCode::Internal, error.to_string()),
    };
    handle
        .emit_frame(encode_error_end_stream(&stream_error).unwrap_or_else(|_| encode_end_stream()));
    handle.close_output();
    Ok(())
}

pub(crate) fn finish_cancelled(handle: &TransportHandle) -> Result<()> {
    finish_failed(handle, &Error::Cancelled)
}

fn checkpoint_context_tokens(checkpoint: &pb::ConversationStateStructure) -> Option<u64> {
    checkpoint
        .token_details
        .as_ref()
        .map(|details| u64::from(details.used_tokens))
}

#[cfg(test)]
mod tests {
    use super::{accept_tool_completion, checkpoint_context_tokens};
    use crate::{cursor::protocol::proto::agent::v1 as pb, run::CommandResult, Error};

    #[test]
    fn compacted_checkpoint_replaces_the_in_memory_context_usage() {
        let compacted = pb::ConversationStateStructure {
            token_details: Some(pb::ConversationTokenDetails {
                used_tokens: 20_000,
                ..Default::default()
            }),
            ..Default::default()
        };

        assert_eq!(checkpoint_context_tokens(&compacted), Some(20_000));
        assert_eq!(
            checkpoint_context_tokens(&pb::ConversationStateStructure::default()),
            None
        );
    }

    #[test]
    fn closing_and_ended_runs_ignore_known_tool_completions() {
        for delivery in [CommandResult::RunClosing, CommandResult::RunEnded] {
            assert!(!accept_tool_completion(delivery, "request", "run", "call").unwrap());
        }
    }

    #[test]
    fn stale_target_remains_an_error() {
        assert!(matches!(
            accept_tool_completion(CommandResult::StaleTarget, "request", "run", "call"),
            Err(Error::RunNotFound(request_id)) if request_id == "request"
        ));
    }
}
