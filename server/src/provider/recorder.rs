//! Records provider requests, responses, usage, and timing asynchronously off the hot path.
use std::{
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
        Arc,
    },
    time::Instant,
};

use tokio::sync::{mpsc, oneshot};

use crate::{
    model::{NewLlmCall, Usage},
    store::{now_ms, BufferedLlmChunk, LlmCallBatch, LlmCallFinishWrite, LlmRequestWrite, Store},
    Result,
};

use super::{is_valid_response_event, FinishReason, ModelEvent};

pub(crate) fn recorded_headers(
    config: &crate::config::ProviderConfig,
    defaults: &[(&str, &str)],
) -> serde_json::Value {
    let mut output = serde_json::Map::new();
    for (name, value) in defaults {
        output.insert((*name).into(), (*value).into());
    }
    for (name, value) in &config.custom_headers {
        if crate::model::is_sensitive_header(name.as_str()) {
            continue;
        }
        if let Ok(value) = value.to_str() {
            output.insert(name.as_str().into(), value.into());
        }
    }
    serde_json::Value::Object(output)
}

#[derive(Clone)]
pub struct CallRecorder {
    inner: Arc<Inner>,
}

pub(crate) struct CancelOnDrop {
    recorder: CallRecorder,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.recorder.enqueue_finish("cancelled", None, None, None);
    }
}

struct Inner {
    detailed: bool,
    record_context_usage: bool,
    started: Instant,
    next_chunk: AtomicI64,
    detail_bytes_remaining: AtomicUsize,
    first_valid_response_recorded: AtomicBool,
    first_text_recorded: AtomicBool,
    finished: AtomicBool,
    tx: mpsc::UnboundedSender<RecorderCmd>,
}

enum RecorderCmd {
    Start {
        call: NewLlmCall,
        created_at_ms: i64,
    },
    Request(LlmRequestWrite),
    ResponseHeaders {
        at_ms: i64,
        elapsed_ms: i64,
        status: u16,
    },
    Chunk {
        at_ms: i64,
        chunk: BufferedLlmChunk,
    },
    FirstMilestones {
        first_valid: Option<(i64, i64)>,
        first_text: Option<(i64, i64)>,
    },
    Usage(Usage),
    Finish(LlmCallFinishWrite),
    #[cfg(test)]
    Flush(oneshot::Sender<()>),
}

const MAX_BUFFERED_CHUNKS: usize = 128;
const MAX_BUFFERED_BYTES: usize = 512 * 1024;
const MAX_DETAILED_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_BUFFER_AGE: std::time::Duration = std::time::Duration::from_millis(200);

impl CallRecorder {
    pub async fn start(store: Store, call: NewLlmCall) -> Result<Self> {
        Self::start_with_context_usage(store, call, true).await
    }

    pub async fn start_with_context_usage(
        store: Store,
        mut call: NewLlmCall,
        record_context_usage: bool,
    ) -> Result<Self> {
        let detailed = store.detailed_logging_cached();
        call.detailed = detailed;
        let created_at_ms = now_ms();
        let started = Instant::now();
        let call_id = call.call_id.clone();
        let (tx, rx) = mpsc::unbounded_channel();
        let _ = tx.send(RecorderCmd::Start {
            call,
            created_at_ms,
        });
        tokio::spawn(run_recorder_worker(store, call_id, detailed, rx));
        Ok(Self {
            inner: Arc::new(Inner {
                detailed,
                record_context_usage,
                started,
                next_chunk: AtomicI64::new(0),
                detail_bytes_remaining: AtomicUsize::new(if detailed {
                    MAX_DETAILED_RESPONSE_BYTES
                } else {
                    0
                }),
                first_valid_response_recorded: AtomicBool::new(false),
                first_text_recorded: AtomicBool::new(false),
                finished: AtomicBool::new(false),
                tx,
            }),
        })
    }

    pub fn is_finished(&self) -> bool {
        self.inner.finished.load(Ordering::Acquire)
    }

    pub(crate) fn cancel_on_drop(&self) -> CancelOnDrop {
        CancelOnDrop {
            recorder: self.clone(),
        }
    }

    pub async fn request(
        &self,
        headers: serde_json::Value,
        body: &serde_json::Value,
    ) -> Result<()> {
        let body_json = serde_json::to_string(body)?;
        let request_bytes = body_json.len() as i64;
        let (headers_json, body_json) = if self.inner.detailed {
            (Some(serde_json::to_string(&headers)?), Some(body_json))
        } else {
            (None, None)
        };
        let _ = self.inner.tx.send(RecorderCmd::Request(LlmRequestWrite {
            headers_json,
            body_json,
            request_bytes,
        }));
        Ok(())
    }

    pub async fn response_headers(&self, status: u16) -> Result<()> {
        let _ = self.inner.tx.send(RecorderCmd::ResponseHeaders {
            at_ms: now_ms(),
            elapsed_ms: elapsed_ms(self.inner.started),
            status,
        });
        Ok(())
    }

    pub async fn response_chunk(&self, data: &[u8]) -> Result<()> {
        if self.is_finished() {
            return Ok(());
        }
        let at_ms = now_ms();
        let elapsed = elapsed_ms(self.inner.started);
        let seq = self.inner.next_chunk.fetch_add(1, Ordering::Relaxed);
        let chunk = if self.inner.detailed && self.reserve_detail_bytes(data.len()) {
            BufferedLlmChunk::new(seq, elapsed, data)
        } else {
            BufferedLlmChunk::metrics(seq, elapsed, data.len())
        };
        let _ = self.inner.tx.send(RecorderCmd::Chunk { at_ms, chunk });
        Ok(())
    }

    fn reserve_detail_bytes(&self, len: usize) -> bool {
        let mut current = self.inner.detail_bytes_remaining.load(Ordering::Acquire);
        loop {
            if current == 0 || current < len {
                if current > 0 {
                    self.inner
                        .detail_bytes_remaining
                        .store(0, Ordering::Release);
                }
                return false;
            }
            match self.inner.detail_bytes_remaining.compare_exchange_weak(
                current,
                current - len,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    pub async fn event(&self, event: &ModelEvent) -> Result<()> {
        let at_ms = now_ms();
        let elapsed = elapsed_ms(self.inner.started);
        let first_valid = if is_valid_response_event(event)
            && self
                .inner
                .first_valid_response_recorded
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            Some((at_ms, elapsed))
        } else {
            None
        };
        let first_text = if matches!(event, ModelEvent::TextDelta(delta) if !delta.trim().is_empty())
            && self
                .inner
                .first_text_recorded
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            Some((at_ms, elapsed))
        } else {
            None
        };
        if first_valid.is_some() || first_text.is_some() {
            let _ = self.inner.tx.send(RecorderCmd::FirstMilestones {
                first_valid,
                first_text,
            });
        }

        match event {
            ModelEvent::Usage(usage) => self.usage(*usage).await?,
            ModelEvent::Done(reason) => self.completed(*reason).await?,
            _ => {}
        }
        Ok(())
    }

    pub async fn usage(&self, mut usage: Usage) -> Result<()> {
        if !self.inner.record_context_usage {
            usage.context_input_tokens = None;
        }
        let _ = self.inner.tx.send(RecorderCmd::Usage(usage));
        Ok(())
    }

    pub async fn completed(&self, reason: FinishReason) -> Result<()> {
        self.enqueue_finish("completed", Some(finish_reason(reason)), None, None);
        Ok(())
    }

    pub async fn failed(&self, error: &crate::Error) -> Result<()> {
        self.enqueue_finish(
            "error",
            None,
            Some(error_kind(error)),
            Some(&error.to_string()),
        );
        Ok(())
    }

    pub async fn cancelled(&self) -> Result<()> {
        self.enqueue_finish("cancelled", None, None, None);
        Ok(())
    }

    fn enqueue_finish(
        &self,
        status: &str,
        reason: Option<&str>,
        error_kind: Option<&str>,
        error_message: Option<&str>,
    ) {
        if self
            .inner
            .finished
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let finished_at_ms = now_ms();
        let duration_ms = elapsed_ms(self.inner.started);
        let _ = self.inner.tx.send(RecorderCmd::Finish(LlmCallFinishWrite {
            status: status.to_owned(),
            finish_reason: reason.map(str::to_owned),
            finished_at_ms,
            duration_ms,
            error_kind: error_kind.map(str::to_owned),
            error_message: error_message.map(str::to_owned),
        }));
    }

    #[cfg(test)]
    pub(crate) async fn flush(&self) {
        let (tx, rx) = oneshot::channel();
        if self.inner.tx.send(RecorderCmd::Flush(tx)).is_ok() {
            let _ = rx.await;
        }
    }
}

async fn run_recorder_worker(
    store: Store,
    call_id: String,
    detailed: bool,
    mut rx: mpsc::UnboundedReceiver<RecorderCmd>,
) {
    let Some(RecorderCmd::Start {
        call,
        created_at_ms,
    }) = rx.recv().await
    else {
        return;
    };
    if let Err(error) = store.start_llm_call_at(&call, created_at_ms).await {
        tracing::warn!(call_id = %call_id, %error, "failed to start LLM call record");
        return;
    }

    let mut batch = LlmCallBatch::default();
    let mut flush_waiters: Vec<oneshot::Sender<()>> = Vec::new();
    let mut flush_deadline: Option<tokio::time::Instant> = None;

    loop {
        let cmd = match flush_deadline {
            Some(deadline) => tokio::select! {
                biased;
                cmd = rx.recv() => cmd,
                _ = tokio::time::sleep_until(deadline) => {
                    flush_batch(&store, &call_id, detailed, &mut batch, &mut flush_waiters).await;
                    flush_deadline = None;
                    continue;
                }
            },
            None => rx.recv().await,
        };

        let Some(cmd) = cmd else {
            if !batch.is_empty() || !flush_waiters.is_empty() {
                flush_batch(&store, &call_id, detailed, &mut batch, &mut flush_waiters).await;
            }
            break;
        };

        let (mut immediate_flush, waiter) = apply_cmd(cmd, &mut batch);
        if let Some(tx) = waiter {
            flush_waiters.push(tx);
        }
        while let Ok(next) = rx.try_recv() {
            let (flush_now, waiter) = apply_cmd(next, &mut batch);
            immediate_flush |= flush_now;
            if let Some(tx) = waiter {
                flush_waiters.push(tx);
            }
        }

        let finished = batch.finish.is_some();
        if immediate_flush
            || finished
            || batch.chunks.len() >= MAX_BUFFERED_CHUNKS
            || batch.chunk_bytes >= MAX_BUFFERED_BYTES
        {
            flush_batch(&store, &call_id, detailed, &mut batch, &mut flush_waiters).await;
            flush_deadline = None;
            if finished {
                break;
            }
        } else if !batch.is_empty() && flush_deadline.is_none() {
            flush_deadline = Some(tokio::time::Instant::now() + MAX_BUFFER_AGE);
        }
    }

    #[cfg(test)]
    while let Ok(cmd) = rx.try_recv() {
        if let RecorderCmd::Flush(tx) = cmd {
            let _ = tx.send(());
        }
    }
}

fn apply_cmd(cmd: RecorderCmd, batch: &mut LlmCallBatch) -> (bool, Option<oneshot::Sender<()>>) {
    match cmd {
        RecorderCmd::Start { .. } => (false, None),
        RecorderCmd::Request(request) => {
            batch.request = Some(request);
            (false, None)
        }
        RecorderCmd::ResponseHeaders {
            at_ms,
            elapsed_ms,
            status,
        } => {
            batch.response_headers = Some((at_ms, elapsed_ms, status));
            (false, None)
        }
        RecorderCmd::Chunk { at_ms, chunk } => {
            batch.first_chunk_at_ms.get_or_insert(at_ms);
            batch.chunk_bytes += chunk.byte_count;
            batch.chunks.push(chunk);
            (false, None)
        }
        RecorderCmd::FirstMilestones {
            first_valid,
            first_text,
        } => {
            if let Some(value) = first_valid {
                batch.first_valid.get_or_insert(value);
            }
            if let Some(value) = first_text {
                batch.first_text.get_or_insert(value);
            }
            (false, None)
        }
        RecorderCmd::Usage(usage) => {
            batch.usage = Some(usage);
            (false, None)
        }
        RecorderCmd::Finish(finish) => {
            if batch.finish.is_none() {
                batch.finish = Some(finish);
            }
            (true, None)
        }
        #[cfg(test)]
        RecorderCmd::Flush(tx) => (true, Some(tx)),
    }
}

async fn flush_batch(
    store: &Store,
    call_id: &str,
    detailed: bool,
    batch: &mut LlmCallBatch,
    flush_waiters: &mut Vec<oneshot::Sender<()>>,
) {
    let snapshot = std::mem::take(batch);
    if !snapshot.is_empty() {
        if let Err(error) = store
            .apply_llm_call_batch(call_id, detailed, &snapshot)
            .await
        {
            tracing::warn!(call_id = %call_id, %error, "failed to persist LLM call batch");
            if detailed && snapshot.has_detail_payloads() {
                let summary_only = snapshot.without_detail_payloads();
                if let Err(error) = store
                    .apply_llm_call_batch(call_id, false, &summary_only)
                    .await
                {
                    tracing::warn!(
                        call_id = %call_id,
                        %error,
                        "failed to persist LLM call summary batch"
                    );
                }
            }
        }
    }
    for tx in flush_waiters.drain(..) {
        let _ = tx.send(());
    }
}

fn elapsed_ms(started: Instant) -> i64 {
    started.elapsed().as_millis().min(i64::MAX as u128) as i64
}

fn finish_reason(reason: FinishReason) -> &'static str {
    match reason {
        FinishReason::Stop => "stop",
        FinishReason::Length => "length",
        FinishReason::ToolUse => "tool_use",
    }
}

fn error_kind(error: &crate::Error) -> &'static str {
    match error {
        crate::Error::Provider(_)
        | crate::Error::ProviderResponse { .. }
        | crate::Error::Http(_) => "provider",
        crate::Error::Cancelled => "cancelled",
        crate::Error::Database(_) | crate::Error::Store(_) => "store",
        _ => "internal",
    }
}

#[cfg(test)]
mod tests {
    use crate::model::{
        ModelConfigInput, ModelType, NewLlmCall, ProviderType, OPENAI_CHAT_ENDPOINT,
    };

    use super::*;

    #[tokio::test]
    async fn dropping_an_unfinished_call_guard_marks_the_call_cancelled() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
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
        let recorder = CallRecorder::start(
            store.clone(),
            NewLlmCall {
                call_id: "cancel-on-drop".into(),
                run_id: "run".into(),
                conversation_id: "conversation".into(),
                provider_call_index: 0,
                model_hash: model.model_hash,
                provider_type: ProviderType::OpenAiChat,
                provider_url: "https://example.com".into(),
                request_type: ProviderType::OpenAiChat,
                request_url: "https://example.com/v1/chat/completions".into(),
                model_id: "test-model".into(),
                display_name: "Test Model".into(),
                reasoning_effort: None,
                fast: false,
                message_count: 1,
                tool_count: 0,
                detailed: false,
            },
        )
        .await
        .unwrap();

        drop(recorder.cancel_on_drop());

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM llm_calls WHERE call_id = ?")
                    .bind("cancel-on-drop")
                    .fetch_optional(store.pool())
                    .await
                    .unwrap();
            if status.as_deref() == Some("cancelled") {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "unfinished recorder stayed running after its stream was dropped"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn compaction_recorder_keeps_billing_tokens_without_polluting_context_usage_anchor() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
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
        let normal = CallRecorder::start(
            store.clone(),
            NewLlmCall {
                call_id: "normal-call".into(),
                run_id: "run-1".into(),
                conversation_id: "conversation".into(),
                provider_call_index: 0,
                model_hash: model.model_hash.clone(),
                provider_type: ProviderType::OpenAiChat,
                provider_url: "https://example.com".into(),
                request_type: ProviderType::OpenAiChat,
                request_url: "https://example.com/v1/chat/completions".into(),
                model_id: "test-model".into(),
                display_name: "Test Model".into(),
                reasoning_effort: None,
                fast: false,
                message_count: 5,
                tool_count: 18,
                detailed: false,
            },
        )
        .await
        .unwrap();
        normal
            .usage(Usage {
                input_tokens: Some(200_000),
                context_input_tokens: Some(200_000),
                output_tokens: Some(50),
                total_tokens: Some(200_050),
                ..Default::default()
            })
            .await
            .unwrap();
        normal.completed(FinishReason::Stop).await.unwrap();
        normal.flush().await;

        let compact = CallRecorder::start_with_context_usage(
            store.clone(),
            NewLlmCall {
                call_id: "compaction-call".into(),
                run_id: "run-1".into(),
                conversation_id: "conversation".into(),
                provider_call_index: 1,
                model_hash: model.model_hash,
                provider_type: ProviderType::OpenAiChat,
                provider_url: "https://example.com".into(),
                request_type: ProviderType::OpenAiChat,
                request_url: "https://example.com/v1/chat/completions".into(),
                model_id: "test-model".into(),
                display_name: "Test Model".into(),
                reasoning_effort: None,
                fast: false,
                message_count: 3,
                tool_count: 0,
                detailed: false,
            },
            false,
        )
        .await
        .unwrap();
        compact
            .usage(Usage {
                input_tokens: Some(5_000),
                context_input_tokens: Some(5_000),
                output_tokens: Some(100),
                total_tokens: Some(5_100),
                ..Default::default()
            })
            .await
            .unwrap();
        compact.completed(FinishReason::Stop).await.unwrap();
        compact.flush().await;

        assert_eq!(
            store.latest_context_usage("conversation").await.unwrap(),
            Some(crate::store::ContextUsageAnchor {
                context_input_tokens: 200_000,
                message_count: 5,
            })
        );
        let (input_tokens, output_tokens): (i64, i64) =
            sqlx::query_as("SELECT input_tokens, output_tokens FROM llm_calls WHERE call_id = ?")
                .bind("compaction-call")
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert_eq!((input_tokens, output_tokens), (5_000, 100));
    }

    #[tokio::test]
    async fn first_event_timestamp_uses_chunk_arrival_instead_of_flush_time() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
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
        let recorder = CallRecorder::start(
            store.clone(),
            NewLlmCall {
                call_id: "chunk-arrival-order".into(),
                run_id: "run".into(),
                conversation_id: "conversation".into(),
                provider_call_index: 0,
                model_hash: model.model_hash,
                provider_type: ProviderType::OpenAiChat,
                provider_url: "https://example.com".into(),
                request_type: ProviderType::OpenAiChat,
                request_url: "https://example.com/v1/chat/completions".into(),
                model_id: "test-model".into(),
                display_name: "Test Model".into(),
                reasoning_effort: None,
                fast: false,
                message_count: 1,
                tool_count: 0,
                detailed: false,
            },
        )
        .await
        .unwrap();

        recorder.response_chunk(b"data: {}\n\n").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        recorder
            .event(&ModelEvent::TextDelta("hi".into()))
            .await
            .unwrap();
        // Wait for the 200ms background flush so the chunk flushes well after the valid response.
        tokio::time::sleep(MAX_BUFFER_AGE + std::time::Duration::from_millis(40)).await;
        recorder.completed(FinishReason::Stop).await.unwrap();
        recorder.flush().await;

        let (first_event, first_valid, first_text): (i64, i64, i64) = sqlx::query_as(
            "SELECT first_event_at_ms, first_valid_response_at_ms, first_text_at_ms FROM llm_calls WHERE call_id = ?",
        )
        .bind("chunk-arrival-order")
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert!(
            first_event <= first_valid,
            "first_event_at_ms ({first_event}) must not trail first_valid_response_at_ms ({first_valid})"
        );
        assert!(
            first_event <= first_text,
            "first_event_at_ms ({first_event}) must not trail first_text_at_ms ({first_text})"
        );
    }

    #[tokio::test]
    async fn hot_path_never_blocks_on_sqlite_writes_and_preserves_monotonic_timings() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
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

        // Hold the SQLite write coordinator for the entire hot path to prove
        // zero SQLite waits occur during start/request/headers/chunk/event/finish.
        let write_guard = store.writes.lock().await;
        let recorder = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            CallRecorder::start(
                store.clone(),
                NewLlmCall {
                    call_id: "timing-call".into(),
                    run_id: "run-timing".into(),
                    conversation_id: "conv-timing".into(),
                    provider_call_index: 0,
                    model_hash: model.model_hash,
                    provider_type: ProviderType::OpenAiChat,
                    provider_url: "https://example.com".into(),
                    request_type: ProviderType::OpenAiChat,
                    request_url: "https://example.com/v1/chat/completions".into(),
                    model_id: "test-model".into(),
                    display_name: "Test Model".into(),
                    reasoning_effort: None,
                    fast: false,
                    message_count: 1,
                    tool_count: 0,
                    detailed: false,
                },
            ),
        )
        .await
        .expect("CallRecorder::start must not block on SQLite write lock")
        .unwrap();

        recorder
            .request(serde_json::json!({}), &serde_json::json!({"hi": true}))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        recorder.response_headers(200).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        recorder.response_chunk(b"data: hello\n\n").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        recorder
            .event(&ModelEvent::TextDelta("hello".into()))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        recorder.completed(FinishReason::Stop).await.unwrap();

        // Hold the write lock another 80ms after completion: persisted duration_ms
        // and finished_at_ms must reflect call completion, not DB write latency.
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        drop(write_guard);
        recorder.flush().await;

        let call = store.llm_call("timing-call").await.unwrap().unwrap();
        assert_eq!(call.status, "completed");
        assert_eq!(call.finish_reason.as_deref(), Some("stop"));
        assert_eq!(call.http_status, Some(200));
        assert_eq!(call.response_bytes, 13);
        assert_eq!(call.stream_event_count, 1);

        // First chunk arrival precedes first valid response and first text,
        // never delayed to a later flush timestamp.
        assert!(call.response_headers_at_ms.unwrap() >= call.created_at_ms);
        assert!(call.first_event_at_ms.unwrap() >= call.response_headers_at_ms.unwrap());
        assert!(call.first_valid_response_at_ms.unwrap() >= call.first_event_at_ms.unwrap());

        // Same TextDelta stamps identical valid-response and first-text timestamps.
        assert_eq!(call.first_valid_response_at_ms, call.first_text_at_ms);
        assert_eq!(call.ttfr_ms, call.ttft_ms);

        // Wall-clock duration matches monotonic duration and excludes the 80ms DB stall.
        let wall_duration = call.finished_at_ms.unwrap() - call.created_at_ms;
        let monotonic_duration = call.duration_ms.unwrap();
        assert!(
            (wall_duration - monotonic_duration).abs() <= 5,
            "wall_duration={wall_duration} diverged from duration_ms={monotonic_duration}"
        );
        assert!(
            monotonic_duration < 80,
            "duration_ms={monotonic_duration} unexpectedly included SQLite lock wait"
        );
    }

    #[tokio::test]
    async fn detailed_chunk_capture_bounds_memory_without_losing_summary_metrics() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        store.set_detailed_logging(true).await.unwrap();
        let recorder = CallRecorder::start(
            store.clone(),
            NewLlmCall {
                call_id: "bounded-detail-call".into(),
                run_id: "run-bounded".into(),
                conversation_id: "conv-bounded".into(),
                provider_call_index: 0,
                model_hash: "test-model-hash".into(),
                provider_type: ProviderType::OpenAiChat,
                provider_url: "https://example.com".into(),
                request_type: ProviderType::OpenAiChat,
                request_url: "https://example.com/v1/chat/completions".into(),
                model_id: "test-model".into(),
                display_name: "Test Model".into(),
                reasoning_effort: None,
                fast: false,
                message_count: 1,
                tool_count: 0,
                detailed: true,
            },
        )
        .await
        .unwrap();

        recorder
            .inner
            .detail_bytes_remaining
            .store(10, Ordering::Release);
        recorder.response_chunk(b"123456").await.unwrap();
        recorder.response_chunk(b"7890123").await.unwrap();
        recorder.response_chunk(b"").await.unwrap();
        recorder.response_chunk(b"abcd").await.unwrap();
        recorder.completed(FinishReason::Stop).await.unwrap();
        recorder.flush().await;

        let call = store
            .llm_call("bounded-detail-call")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(call.status, "completed");
        assert_eq!(call.response_bytes, 17);
        assert_eq!(call.stream_event_count, 4);
        let chunks = store.llm_call_chunks("bounded-detail-call").await.unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].data, "123456");
    }
}
