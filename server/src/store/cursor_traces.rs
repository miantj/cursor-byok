//! Persists Cursor request traces and artifacts.
use sqlx::Row;

use crate::{
    model::{CursorRunTraceArtifact, CursorRunTraceSummary},
    Result,
};

use super::{BlobId, Store};

pub(crate) struct CursorTraceArtifactWrite {
    pub(crate) artifact_type: &'static str,
    pub(crate) source: &'static str,
    pub(crate) data: Vec<u8>,
    pub(crate) byte_count: usize,
    pub(crate) created_at_ms: i64,
}

#[derive(Default)]
pub(crate) struct CursorTraceData {
    pub(crate) request_bytes: i64,
    pub(crate) response_bytes: i64,
    pub(crate) response_event_count: i64,
    pub(crate) http_status: Option<u16>,
    pub(crate) first_response_at_ms: Option<i64>,
    pub(crate) artifacts: Vec<CursorTraceArtifactWrite>,
}

pub(crate) struct CursorTraceFinish {
    pub(crate) status: &'static str,
    pub(crate) error: Option<String>,
    pub(crate) finished_at_ms: i64,
    pub(crate) data: CursorTraceData,
}

impl Store {
    /// Every request has a summary; the setting controls payload capture only.
    pub(crate) async fn start_cursor_trace(
        &self,
        request_id: &str,
        conversation_id: Option<&str>,
        route: &str,
        model_id: Option<&str>,
        received_at_ms: i64,
    ) -> Result<bool> {
        let _write = self.writes.lock().await;
        let detailed = self.detailed_logging().await.unwrap_or_else(|error| {
            tracing::warn!(%request_id, %error, "failed to read Cursor trace detail setting");
            false
        });
        sqlx::query(
            "INSERT INTO cursor_run_traces(
                request_id, conversation_id, route, model_id, status, received_at_ms
             ) VALUES (?, ?, ?, ?, 'running', ?)",
        )
        .bind(request_id)
        .bind(conversation_id)
        .bind(route)
        .bind(model_id)
        .bind(received_at_ms)
        .execute(&self.pool)
        .await?;
        Ok(detailed)
    }

    pub(crate) async fn finish_cursor_trace(
        &self,
        request_id: &str,
        received_at_ms: i64,
        finish: &CursorTraceFinish,
    ) -> Result<()> {
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let data = &finish.data;
        let updated = sqlx::query(
            "UPDATE cursor_run_traces SET status = ?, finished_at_ms = ?, error_message = ?,
                request_bytes = ?, response_bytes = ?, response_event_count = ?,
                http_status = ?, first_response_at_ms = ?
             WHERE request_id = ? AND received_at_ms = ? AND status = 'running'",
        )
        .bind(finish.status)
        .bind(finish.finished_at_ms)
        .bind(finish.error.as_deref())
        .bind(data.request_bytes)
        .bind(data.response_bytes)
        .bind(data.response_event_count)
        .bind(data.http_status.map(i64::from))
        .bind(data.first_response_at_ms)
        .bind(request_id)
        .bind(received_at_ms)
        .execute(&mut *tx)
        .await?;
        // Cleanup may have removed the running row. Never recreate it or its blobs.
        if updated.rows_affected() == 1 {
            for (seq, artifact) in data.artifacts.iter().enumerate() {
                let blob_id = BlobId::digest(&artifact.data);
                Self::put_blob_tx(&mut tx, &blob_id, &artifact.data, &[]).await?;
                let metadata = serde_json::json!({
                    "byte_count": artifact.byte_count,
                    "truncated": artifact.byte_count != artifact.data.len(),
                });
                sqlx::query(
                    "INSERT INTO cursor_run_trace_artifacts(
                        request_id, seq, artifact_type, source, blob_id, metadata_json, created_at_ms
                     ) VALUES (?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(request_id)
                .bind(seq as i64)
                .bind(artifact.artifact_type)
                .bind(artifact.source)
                .bind(blob_id.as_bytes().as_slice())
                .bind(metadata.to_string())
                .bind(artifact.created_at_ms)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn cursor_trace(&self, request_id: &str) -> Result<Option<CursorRunTraceSummary>> {
        sqlx::query(
            "SELECT request_id, conversation_id, route, model_id, status, request_bytes,
                    response_bytes, response_event_count, http_status, received_at_ms,
                    first_response_at_ms, finished_at_ms, error_message
             FROM cursor_run_traces WHERE request_id = ?",
        )
        .bind(request_id)
        .fetch_optional(&self.pool)
        .await?
        .map(trace_from_row)
        .transpose()
    }

    pub async fn official_cursor_traces(&self, limit: i64) -> Result<Vec<CursorRunTraceSummary>> {
        let rows = sqlx::query(
            "SELECT request_id, conversation_id, route, model_id, status, request_bytes,
                    response_bytes, response_event_count, http_status, received_at_ms,
                    first_response_at_ms, finished_at_ms, error_message
             FROM cursor_run_traces WHERE route = 'cursor_official'
             ORDER BY received_at_ms DESC LIMIT ?",
        )
        .bind(limit.clamp(1, 500))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(trace_from_row).collect()
    }

    pub async fn cursor_trace_artifacts(
        &self,
        request_id: &str,
    ) -> Result<Vec<CursorRunTraceArtifact>> {
        let rows = sqlx::query(
            "SELECT a.seq, a.artifact_type, a.source, a.metadata_json,
                    a.created_at_ms, b.data
             FROM cursor_run_trace_artifacts a
             JOIN blobs b ON b.blob_id = a.blob_id
             WHERE a.request_id = ? ORDER BY a.seq",
        )
        .bind(request_id)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(CursorRunTraceArtifact {
                    seq: row.try_get("seq")?,
                    artifact_type: row.try_get("artifact_type")?,
                    source: row.try_get("source")?,
                    metadata: serde_json::from_str(row.try_get("metadata_json")?)?,
                    created_at_ms: row.try_get("created_at_ms")?,
                    data: row.try_get("data")?,
                })
            })
            .collect()
    }
}

fn trace_from_row(row: sqlx::sqlite::SqliteRow) -> Result<CursorRunTraceSummary> {
    Ok(CursorRunTraceSummary {
        request_id: row.try_get("request_id")?,
        conversation_id: row.try_get("conversation_id")?,
        route: row.try_get("route")?,
        model_id: row.try_get("model_id")?,
        status: row.try_get("status")?,
        request_bytes: row.try_get("request_bytes")?,
        response_bytes: row.try_get("response_bytes")?,
        response_event_count: row.try_get("response_event_count")?,
        http_status: row.try_get("http_status")?,
        received_at_ms: row.try_get("received_at_ms")?,
        first_response_at_ms: row.try_get("first_response_at_ms")?,
        finished_at_ms: row.try_get("finished_at_ms")?,
        error_message: row.try_get("error_message")?,
    })
}
