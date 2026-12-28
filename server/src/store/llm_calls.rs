//! Persists provider call payloads, timing, and usage.
use std::sync::atomic::Ordering;

use sqlx::Row;

use crate::{
    model::{LlmCallRequest, LlmCallResponseChunk, LlmCallSummary, NewLlmCall, Usage},
    Result,
};

use super::{now_ms, Store};

const SUMMARY_COLUMNS: &str = "call_id, run_id, conversation_id, provider_call_index,
    model_hash, provider_type, provider_url, request_type,
    request_url, model_id, display_name, status,
    finish_reason, created_at_ms, request_started_at_ms, response_headers_at_ms,
    first_event_at_ms, first_text_at_ms, finished_at_ms, queue_ms,
    ttfb_ms, ttft_ms, duration_ms, input_tokens,
    output_tokens, total_tokens, cache_read_tokens, cache_write_tokens,
    reasoning_tokens, usage_json, message_count, tool_count,
    request_bytes, response_bytes, stream_event_count, http_status,
    error_kind, error_message, detailed, reasoning_effort,
    fast, first_valid_response_at_ms, ttfr_ms";

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ContextUsageAnchor {
    pub(crate) context_input_tokens: u64,
    pub(crate) message_count: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct BufferedLlmChunk {
    pub(crate) seq: i64,
    pub(crate) elapsed_ms: i64,
    pub(crate) data: Option<Vec<u8>>,
    pub(crate) byte_count: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct LlmRequestWrite {
    pub(crate) headers_json: Option<String>,
    pub(crate) body_json: Option<String>,
    pub(crate) request_bytes: i64,
}

#[derive(Clone, Debug)]
pub(crate) struct LlmCallFinishWrite {
    pub(crate) status: String,
    pub(crate) finish_reason: Option<String>,
    pub(crate) finished_at_ms: i64,
    pub(crate) duration_ms: i64,
    pub(crate) error_kind: Option<String>,
    pub(crate) error_message: Option<String>,
}

#[derive(Default)]
pub(crate) struct LlmCallBatch {
    pub(crate) request: Option<LlmRequestWrite>,
    pub(crate) response_headers: Option<(i64, i64, u16)>,
    pub(crate) first_chunk_at_ms: Option<i64>,
    pub(crate) chunks: Vec<BufferedLlmChunk>,
    pub(crate) chunk_bytes: usize,
    pub(crate) first_valid: Option<(i64, i64)>,
    pub(crate) first_text: Option<(i64, i64)>,
    pub(crate) usage: Option<Usage>,
    pub(crate) finish: Option<LlmCallFinishWrite>,
}

impl LlmCallBatch {
    pub(crate) fn is_empty(&self) -> bool {
        self.request.is_none()
            && self.response_headers.is_none()
            && self.chunks.is_empty()
            && self.first_valid.is_none()
            && self.first_text.is_none()
            && self.usage.is_none()
            && self.finish.is_none()
    }

    pub(crate) fn has_non_terminal_updates(&self) -> bool {
        self.request.is_some()
            || self.response_headers.is_some()
            || !self.chunks.is_empty()
            || self.first_valid.is_some()
            || self.first_text.is_some()
            || self.usage.is_some()
    }

    pub(crate) fn has_detail_payloads(&self) -> bool {
        self.request
            .as_ref()
            .is_some_and(|request| request.body_json.is_some())
            || self.chunks.iter().any(|chunk| chunk.data.is_some())
    }

    pub(crate) fn without_detail_payloads(&self) -> Self {
        Self {
            request: self.request.as_ref().map(|request| LlmRequestWrite {
                headers_json: None,
                body_json: None,
                request_bytes: request.request_bytes,
            }),
            response_headers: self.response_headers,
            first_chunk_at_ms: self.first_chunk_at_ms,
            chunks: self
                .chunks
                .iter()
                .map(|chunk| {
                    BufferedLlmChunk::metrics(chunk.seq, chunk.elapsed_ms, chunk.byte_count)
                })
                .collect(),
            chunk_bytes: self.chunk_bytes,
            first_valid: self.first_valid,
            first_text: self.first_text,
            usage: self.usage,
            finish: self.finish.clone(),
        }
    }
}

impl BufferedLlmChunk {
    pub(crate) fn new(seq: i64, elapsed_ms: i64, data: &[u8]) -> Self {
        Self {
            seq,
            elapsed_ms,
            data: Some(data.to_vec()),
            byte_count: data.len(),
        }
    }

    pub(crate) fn metrics(seq: i64, elapsed_ms: i64, byte_count: usize) -> Self {
        Self {
            seq,
            elapsed_ms,
            data: None,
            byte_count,
        }
    }
}

impl Store {
    pub async fn detailed_logging(&self) -> Result<bool> {
        let value: String = sqlx::query_scalar(
            "SELECT value_json FROM service_settings WHERE setting_key = 'llm_detailed_logging'",
        )
        .fetch_one(&self.pool)
        .await?;
        let enabled = serde_json::from_str(&value)?;
        self.detailed_logging.store(enabled, Ordering::Release);
        Ok(enabled)
    }

    pub async fn set_detailed_logging(&self, enabled: bool) -> Result<()> {
        let _write = self.writes.lock().await;
        sqlx::query(
            "INSERT INTO service_settings(setting_key, value_json, updated_at_ms) VALUES ('llm_detailed_logging', ?, ?) ON CONFLICT(setting_key) DO UPDATE SET value_json = excluded.value_json, updated_at_ms = excluded.updated_at_ms",
        )
        .bind(serde_json::to_string(&enabled)?)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        self.detailed_logging.store(enabled, Ordering::Release);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn start_llm_call(&self, call: &NewLlmCall) -> Result<()> {
        self.start_llm_call_at(call, now_ms()).await
    }

    pub(crate) async fn start_llm_call_at(
        &self,
        call: &NewLlmCall,
        created_at_ms: i64,
    ) -> Result<()> {
        let _write = self.writes.lock().await;
        sqlx::query(
            r#"INSERT INTO llm_calls(
                call_id, run_id, conversation_id, provider_call_index, model_hash,
                provider_type, provider_url, request_type, request_url, model_id, display_name,
                reasoning_effort, fast, status,
                created_at_ms, request_started_at_ms, queue_ms, message_count, tool_count, detailed
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'running', ?, ?, 0, ?, ?, ?)"#,
        )
        .bind(&call.call_id)
        .bind(&call.run_id)
        .bind(&call.conversation_id)
        .bind(call.provider_call_index)
        .bind(&call.model_hash)
        .bind(call.provider_type.as_str())
        .bind(&call.provider_url)
        .bind(call.request_type.as_str())
        .bind(&call.request_url)
        .bind(&call.model_id)
        .bind(&call.display_name)
        .bind(&call.reasoning_effort)
        .bind(call.fast)
        .bind(created_at_ms)
        .bind(created_at_ms)
        .bind(call.message_count as i64)
        .bind(call.tool_count as i64)
        .bind(call.detailed)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(crate) async fn apply_llm_call_batch(
        &self,
        call_id: &str,
        detailed: bool,
        batch: &LlmCallBatch,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let usage_json = batch
            .usage
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let has_usage = batch.usage.is_some();
        let chunk_bytes = batch.chunk_bytes.min(i64::MAX as usize) as i64;
        let chunk_count = batch.chunks.len() as i64;
        let _write = self.writes.lock().await;
        let mut transaction = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        if detailed {
            if let Some(request) = &batch.request {
                if let (Some(headers_json), Some(body_json)) =
                    (&request.headers_json, &request.body_json)
                {
                    sqlx::query("INSERT INTO llm_call_requests(call_id, headers_json, body_json, byte_count) SELECT ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM llm_calls WHERE call_id = ?)")
                        .bind(call_id)
                        .bind(headers_json)
                        .bind(body_json)
                        .bind(request.request_bytes)
                        .bind(call_id)
                        .execute(&mut *transaction)
                        .await?;
                }
            }
            for chunk in &batch.chunks {
                let Some(data) = chunk.data.as_deref() else {
                    continue;
                };
                sqlx::query("INSERT INTO llm_call_response_chunks(call_id, seq, received_offset_ms, data, byte_count) SELECT ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM llm_calls WHERE call_id = ?)")
                    .bind(call_id)
                    .bind(chunk.seq)
                    .bind(chunk.elapsed_ms)
                    .bind(data)
                    .bind(chunk.byte_count as i64)
                    .bind(call_id)
                    .execute(&mut *transaction)
                    .await?;
            }
        }
        if batch.has_non_terminal_updates() {
            let usage = batch.usage.unwrap_or_default();
            sqlx::query(
                r#"UPDATE llm_calls
                SET request_bytes = COALESCE(?, request_bytes),
                    response_headers_at_ms = COALESCE(?, response_headers_at_ms),
                    ttfb_ms = COALESCE(?, ttfb_ms),
                    http_status = COALESCE(?, http_status),
                    first_event_at_ms = COALESCE(first_event_at_ms, ?),
                    response_bytes = response_bytes + ?,
                    stream_event_count = stream_event_count + ?,
                    first_valid_response_at_ms = COALESCE(first_valid_response_at_ms, ?),
                    ttfr_ms = COALESCE(ttfr_ms, ?),
                    first_text_at_ms = COALESCE(first_text_at_ms, ?),
                    ttft_ms = COALESCE(ttft_ms, ?),
                    input_tokens = CASE WHEN ? THEN ? ELSE input_tokens END,
                    output_tokens = CASE WHEN ? THEN ? ELSE output_tokens END,
                    total_tokens = CASE WHEN ? THEN ? ELSE total_tokens END,
                    cache_read_tokens = CASE WHEN ? THEN ? ELSE cache_read_tokens END,
                    cache_write_tokens = CASE WHEN ? THEN ? ELSE cache_write_tokens END,
                    reasoning_tokens = CASE WHEN ? THEN ? ELSE reasoning_tokens END,
                    usage_json = CASE WHEN ? THEN ? ELSE usage_json END
                WHERE call_id = ?"#,
            )
            .bind(batch.request.as_ref().map(|request| request.request_bytes))
            .bind(batch.response_headers.map(|(at_ms, _, _)| at_ms))
            .bind(batch.response_headers.map(|(_, elapsed_ms, _)| elapsed_ms))
            .bind(
                batch
                    .response_headers
                    .map(|(_, _, status)| i64::from(status)),
            )
            .bind(batch.first_chunk_at_ms)
            .bind(chunk_bytes)
            .bind(chunk_count)
            .bind(batch.first_valid.map(|(at_ms, _)| at_ms))
            .bind(batch.first_valid.map(|(_, elapsed_ms)| elapsed_ms))
            .bind(batch.first_text.map(|(at_ms, _)| at_ms))
            .bind(batch.first_text.map(|(_, elapsed_ms)| elapsed_ms))
            .bind(has_usage)
            .bind(as_i64(usage.input_tokens))
            .bind(has_usage)
            .bind(as_i64(usage.output_tokens))
            .bind(has_usage)
            .bind(as_i64(usage.total_tokens))
            .bind(has_usage)
            .bind(as_i64(usage.cache_read_tokens))
            .bind(has_usage)
            .bind(as_i64(usage.cache_write_tokens))
            .bind(has_usage)
            .bind(as_i64(usage.reasoning_tokens))
            .bind(has_usage)
            .bind(usage_json)
            .bind(call_id)
            .execute(&mut *transaction)
            .await?;
        }
        if let Some(finish) = &batch.finish {
            sqlx::query("UPDATE llm_calls SET status = ?, finish_reason = ?, finished_at_ms = ?, duration_ms = ?, error_kind = ?, error_message = ? WHERE call_id = ? AND status = 'running'")
                .bind(&finish.status)
                .bind(finish.finish_reason.as_deref())
                .bind(finish.finished_at_ms)
                .bind(finish.duration_ms)
                .bind(finish.error_kind.as_deref())
                .bind(finish.error_message.as_deref())
                .bind(call_id)
                .execute(&mut *transaction)
                .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn record_llm_request(
        &self,
        call_id: &str,
        headers: &serde_json::Value,
        body: &serde_json::Value,
        detailed: bool,
    ) -> Result<()> {
        let body_json = serde_json::to_string(body)?;
        let request_bytes = body_json.len() as i64;
        let (headers_json, body_json) = if detailed {
            (Some(serde_json::to_string(headers)?), Some(body_json))
        } else {
            (None, None)
        };
        let batch = LlmCallBatch {
            request: Some(LlmRequestWrite {
                headers_json,
                body_json,
                request_bytes,
            }),
            ..LlmCallBatch::default()
        };
        self.apply_llm_call_batch(call_id, detailed, &batch).await
    }

    #[cfg(test)]
    pub(crate) async fn record_llm_chunk(
        &self,
        call_id: &str,
        seq: i64,
        elapsed_ms: i64,
        data: &[u8],
        detailed: bool,
    ) -> Result<()> {
        let chunk = if detailed {
            BufferedLlmChunk::new(seq, elapsed_ms, data)
        } else {
            BufferedLlmChunk::metrics(seq, elapsed_ms, data.len())
        };
        let batch = LlmCallBatch {
            first_chunk_at_ms: Some(now_ms()),
            chunk_bytes: chunk.byte_count,
            chunks: vec![chunk],
            ..LlmCallBatch::default()
        };
        self.apply_llm_call_batch(call_id, detailed, &batch).await
    }

    #[cfg(test)]
    pub(crate) async fn record_llm_usage(&self, call_id: &str, usage: Usage) -> Result<()> {
        let batch = LlmCallBatch {
            usage: Some(usage),
            ..LlmCallBatch::default()
        };
        self.apply_llm_call_batch(call_id, false, &batch).await
    }

    pub async fn finish_llm_call(
        &self,
        call_id: &str,
        status: &str,
        finish_reason: Option<&str>,
        elapsed_ms: i64,
        error_kind: Option<&str>,
        error_message: Option<&str>,
    ) -> Result<()> {
        let _write = self.writes.lock().await;
        sqlx::query("UPDATE llm_calls SET status = ?, finish_reason = ?, finished_at_ms = ?, duration_ms = ?, error_kind = ?, error_message = ? WHERE call_id = ? AND status = 'running'")
            .bind(status)
            .bind(finish_reason)
            .bind(now_ms())
            .bind(elapsed_ms)
            .bind(error_kind)
            .bind(error_message)
            .bind(call_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn latest_context_usage(
        &self,
        conversation_id: &str,
    ) -> Result<Option<ContextUsageAnchor>> {
        let row = sqlx::query(
            "SELECT usage_json, message_count FROM llm_calls
             WHERE conversation_id = ?
               AND json_extract(usage_json, '$.context_input_tokens') IS NOT NULL
             ORDER BY created_at_ms DESC, rowid DESC
             LIMIT 1",
        )
        .bind(conversation_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let usage: Usage = serde_json::from_str(row.try_get("usage_json")?)?;
        let Some(context_input_tokens) = usage.context_input_tokens else {
            return Ok(None);
        };
        let message_count = row.try_get::<i64, _>("message_count")?;
        let Ok(message_count) = usize::try_from(message_count) else {
            return Ok(None);
        };
        Ok(Some(ContextUsageAnchor {
            context_input_tokens,
            message_count,
        }))
    }

    pub async fn latest_model_hash(&self) -> Result<Option<String>> {
        let row = sqlx::query(
            "SELECT model_hash FROM llm_calls
             WHERE model_hash IS NOT NULL AND trim(model_hash) != ''
             ORDER BY created_at_ms DESC, rowid DESC
             LIMIT 1",
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(match row {
            Some(row) => Some(row.try_get("model_hash")?),
            None => None,
        })
    }

    pub async fn llm_calls(&self, limit: i64) -> Result<Vec<LlmCallSummary>> {
        let rows = sqlx::query(&format!(
            "SELECT {SUMMARY_COLUMNS} FROM llm_calls ORDER BY created_at_ms DESC LIMIT ?"
        ))
        .bind(limit.clamp(1, 500))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(summary_from_row).collect()
    }

    pub async fn llm_call(&self, call_id: &str) -> Result<Option<LlmCallSummary>> {
        sqlx::query(&format!(
            "SELECT {SUMMARY_COLUMNS} FROM llm_calls WHERE call_id = ?"
        ))
        .bind(call_id)
        .fetch_optional(&self.pool)
        .await?
        .map(summary_from_row)
        .transpose()
    }

    pub async fn llm_call_request(&self, call_id: &str) -> Result<Option<LlmCallRequest>> {
        let row = sqlx::query(
            "SELECT headers_json, body_json, byte_count FROM llm_call_requests WHERE call_id = ?",
        )
        .bind(call_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            Ok(LlmCallRequest {
                headers: serde_json::from_str(row.try_get("headers_json")?)?,
                body: serde_json::from_str(row.try_get("body_json")?)?,
                byte_count: row.try_get("byte_count")?,
            })
        })
        .transpose()
    }

    pub async fn llm_call_chunks(&self, call_id: &str) -> Result<Vec<LlmCallResponseChunk>> {
        let rows = sqlx::query("SELECT seq, received_offset_ms, data, byte_count FROM llm_call_response_chunks WHERE call_id = ? ORDER BY seq")
            .bind(call_id)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|row| {
                Ok(LlmCallResponseChunk {
                    seq: row.try_get("seq")?,
                    received_offset_ms: row.try_get("received_offset_ms")?,
                    data: String::from_utf8_lossy(&row.try_get::<Vec<u8>, _>("data")?).into_owned(),
                    byte_count: row.try_get("byte_count")?,
                })
            })
            .collect()
    }
}

fn as_i64(value: Option<u64>) -> Option<i64> {
    value.map(|value| value.min(i64::MAX as u64) as i64)
}

fn summary_from_row(row: sqlx::sqlite::SqliteRow) -> Result<LlmCallSummary> {
    let usage = row.try_get::<Option<String>, _>("usage_json")?;
    Ok(LlmCallSummary {
        call_id: row.try_get("call_id")?,
        run_id: row.try_get("run_id")?,
        conversation_id: row.try_get("conversation_id")?,
        provider_call_index: row.try_get("provider_call_index")?,
        model_hash: row.try_get("model_hash")?,
        provider_type: row.try_get("provider_type")?,
        provider_url: row.try_get("provider_url")?,
        request_type: row.try_get("request_type")?,
        request_url: row.try_get("request_url")?,
        model_id: row.try_get("model_id")?,
        display_name: row.try_get("display_name")?,
        reasoning_effort: row.try_get("reasoning_effort")?,
        fast: Some(row.try_get("fast")?),
        status: row.try_get("status")?,
        finish_reason: row.try_get("finish_reason")?,
        created_at_ms: row.try_get("created_at_ms")?,
        request_started_at_ms: row.try_get("request_started_at_ms")?,
        response_headers_at_ms: row.try_get("response_headers_at_ms")?,
        first_event_at_ms: row.try_get("first_event_at_ms")?,
        first_text_at_ms: row.try_get("first_text_at_ms")?,
        first_valid_response_at_ms: row.try_get("first_valid_response_at_ms")?,
        finished_at_ms: row.try_get("finished_at_ms")?,
        queue_ms: row.try_get("queue_ms")?,
        ttfb_ms: row.try_get("ttfb_ms")?,
        ttft_ms: row.try_get("ttft_ms")?,
        ttfr_ms: row.try_get("ttfr_ms")?,
        duration_ms: row.try_get("duration_ms")?,
        input_tokens: row.try_get("input_tokens")?,
        output_tokens: row.try_get("output_tokens")?,
        total_tokens: row.try_get("total_tokens")?,
        cache_read_tokens: row.try_get("cache_read_tokens")?,
        cache_write_tokens: row.try_get("cache_write_tokens")?,
        reasoning_tokens: row.try_get("reasoning_tokens")?,
        usage: usage
            .map(|value| serde_json::from_str(&value))
            .transpose()?,
        message_count: row.try_get("message_count")?,
        tool_count: row.try_get("tool_count")?,
        request_bytes: row.try_get("request_bytes")?,
        response_bytes: row.try_get("response_bytes")?,
        stream_event_count: row.try_get("stream_event_count")?,
        http_status: row.try_get("http_status")?,
        error_kind: row.try_get("error_kind")?,
        error_message: row.try_get("error_message")?,
        detailed: row.try_get("detailed")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ProviderType;

    /// Calls must persist even when `model_hash` has no matching `model_configs` row.
    #[tokio::test]
    async fn calls_record_without_a_model_config_row() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let model_hash = "orphan-model-hash";
        store
            .start_llm_call(&NewLlmCall {
                call_id: "orphan-call".into(),
                run_id: "run".into(),
                conversation_id: "conversation".into(),
                provider_call_index: 0,
                model_hash: model_hash.into(),
                provider_type: ProviderType::OpenAiChat,
                provider_url: "https://example.invalid".into(),
                request_type: ProviderType::OpenAiChat,
                request_url: "https://example.invalid/chat/completions".into(),
                model_id: "gpt-test".into(),
                display_name: "GPT Test".into(),
                reasoning_effort: None,
                fast: false,
                message_count: 1,
                tool_count: 0,
                detailed: false,
            })
            .await
            .unwrap();
        store
            .finish_llm_call("orphan-call", "completed", None, 10, None, None)
            .await
            .unwrap();
        let overview = store
            .overview(None, None, Some(&format!("[\"{model_hash}\"]")), None)
            .await
            .unwrap();
        assert_eq!(overview.metrics.llm_calls, 1);
        assert_eq!(overview.metrics.successful_calls, 1);
        assert_eq!(overview.model_token_usage.len(), 1);
        assert_eq!(overview.model_token_usage[0].model_name, "GPT Test");
        assert_eq!(
            overview.model_token_usage[0].token_usage,
            overview.metrics.token_usage
        );
        assert!(store.llm_call("orphan-call").await.unwrap().is_some());
        assert_eq!(store.llm_calls(10).await.unwrap().len(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn daily_buckets_handle_skipped_and_repeated_midnights() {
        // Isolate TZ and chrono's local-time cache from parallel tests.
        for tz in ["Africa/Cairo", "America/Havana"] {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .env("TZ", tz)
                .arg("overview_groups_calls_after_model_hash_is_cleared")
                .output()
                .unwrap();
            assert!(
                result.status.success()
                    && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
                "{tz}: {}",
                String::from_utf8_lossy(&result.stdout)
            );
        }
    }

    #[tokio::test]
    async fn overview_groups_calls_after_model_hash_is_cleared() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        for (call_id, model_id, display_name, input_tokens) in [
            ("alpha-call", "alpha", "Alpha", 100_u64),
            ("beta-call", "beta", "Beta", 40_u64),
        ] {
            store
                .start_llm_call(&NewLlmCall {
                    call_id: call_id.into(),
                    run_id: format!("run-{call_id}"),
                    conversation_id: "conversation".into(),
                    provider_call_index: 0,
                    model_hash: format!("hash-{model_id}"),
                    provider_type: ProviderType::OpenAiChat,
                    provider_url: "https://example.invalid".into(),
                    request_type: ProviderType::OpenAiChat,
                    request_url: "https://example.invalid/chat/completions".into(),
                    model_id: model_id.into(),
                    display_name: display_name.into(),
                    reasoning_effort: None,
                    fast: false,
                    message_count: 1,
                    tool_count: 0,
                    detailed: false,
                })
                .await
                .unwrap();
            store
                .record_llm_usage(
                    call_id,
                    Usage {
                        input_tokens: Some(input_tokens),
                        output_tokens: Some(10),
                        total_tokens: Some(input_tokens + 10),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        let filtered = store
            .overview(None, None, Some(r#"["hash-beta"]"#), None)
            .await
            .unwrap();
        assert_eq!(filtered.metrics.llm_calls, 0);
        assert_eq!(filtered.metrics.token_usage, 50);
        assert_eq!(
            filtered
                .token_usage_series
                .iter()
                .map(|b| b.input_tokens + b.output_tokens)
                .sum::<i64>(),
            50
        );
        let today = chrono::Local::now().date_naive();
        let last = filtered.token_usage_series.last().unwrap();
        assert_eq!(
            chrono::DateTime::from_timestamp_millis(last.bucket_start_ms)
                .unwrap()
                .with_timezone(&chrono::Local)
                .date_naive(),
            today
        );
        assert_eq!(last.input_tokens, 40);
        assert_eq!(filtered.model_token_usage.len(), 1);
        assert_eq!(filtered.model_token_usage[0].model_hash, "hash-beta");

        // Cross midnight on both US daylight-saving transitions. A UTC
        // bucket or a fixed 24-hour increment misplaces one of these calls.
        use chrono::{Local, TimeZone};
        for (month, day) in [(3, 10), (11, 3)] {
            let midnight = |d| {
                Local
                    .with_ymd_and_hms(2024, month, d, 0, 0, 0)
                    .earliest()
                    .unwrap()
                    .timestamp_millis()
            };
            let boundary = midnight(day + 1);
            sqlx::query("UPDATE llm_calls SET created_at_ms = CASE WHEN call_id='alpha-call' THEN ? ELSE ? END")
                .bind(boundary - 1)
                .bind(boundary)
                .execute(store.pool())
                .await
                .unwrap();
            let daily = store
                .overview(
                    Some(midnight(day)),
                    Some(midnight(day + 2)),
                    None,
                    Some(86_400_000),
                )
                .await
                .unwrap();
            let buckets = daily
                .token_usage_series
                .iter()
                .map(|bucket| (bucket.bucket_start_ms, bucket.input_tokens))
                .collect::<Vec<_>>();
            assert_eq!(buckets, [(midnight(day), 100), (boundary, 40)]);
        }

        // 2026-04-24 has no local midnight in Cairo.
        sqlx::query("UPDATE llm_calls SET created_at_ms = 1777021200000")
            .execute(store.pool())
            .await
            .unwrap();
        let daily = store
            .overview(
                Some(1776859200000),
                Some(1777161600000),
                None,
                Some(86_400_000),
            )
            .await
            .unwrap();
        assert_eq!(daily.metrics.input_tokens, 140);
        assert_eq!(
            daily
                .token_usage_series
                .iter()
                .map(|b| b.input_tokens)
                .sum::<i64>(),
            140
        );

        sqlx::query("UPDATE llm_calls SET model_hash = NULL")
            .execute(store.pool())
            .await
            .unwrap();

        let overview = store.overview(None, None, None, None).await.unwrap();
        let mut usage = overview
            .model_token_usage
            .iter()
            .map(|model| {
                (
                    model.model_hash.as_str(),
                    model.model_name.as_str(),
                    model.token_usage,
                )
            })
            .collect::<Vec<_>>();
        usage.sort_by_key(|row| row.0);
        assert_eq!(usage, [("alpha", "Alpha", 110), ("beta", "Beta", 50)]);
        assert_eq!(
            overview
                .model_token_usage
                .iter()
                .map(|model| model.token_usage)
                .sum::<i64>(),
            overview.metrics.token_usage
        );
    }

    #[tokio::test]
    async fn latest_context_usage_follows_conversation_chronology() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();

        for (call_id, model_id, context_input_tokens, message_count) in [
            ("call-a-1", "model-a", 100_u64, 3_usize),
            ("call-b", "model-b", 200_u64, 5_usize),
            ("call-a-2", "model-a", 300_u64, 7_usize),
        ] {
            store
                .start_llm_call(&NewLlmCall {
                    call_id: call_id.into(),
                    run_id: format!("run-{call_id}"),
                    conversation_id: "conversation".into(),
                    provider_call_index: 0,
                    model_hash: model_id.into(),
                    provider_type: ProviderType::OpenAiChat,
                    provider_url: "https://example.invalid".into(),
                    request_type: ProviderType::OpenAiChat,
                    request_url: "https://example.invalid/chat/completions".into(),
                    model_id: model_id.into(),
                    display_name: model_id.into(),
                    reasoning_effort: None,
                    fast: false,
                    message_count,
                    tool_count: 0,
                    detailed: false,
                })
                .await
                .unwrap();
            store
                .record_llm_usage(
                    call_id,
                    Usage {
                        input_tokens: Some(context_input_tokens),
                        context_input_tokens: Some(context_input_tokens),
                        output_tokens: Some(10),
                        total_tokens: Some(context_input_tokens + 10),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }

        assert_eq!(
            store.latest_context_usage("conversation").await.unwrap(),
            Some(ContextUsageAnchor {
                context_input_tokens: 300,
                message_count: 7,
            })
        );
        assert_eq!(store.latest_context_usage("other").await.unwrap(), None);
    }
}
