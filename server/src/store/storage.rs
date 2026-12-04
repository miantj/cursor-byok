//! Row accounting and cleanup for disposable observability data.

use serde::{Deserialize, Serialize};

use crate::{Error, Result};

use super::{now_ms, Store};

#[cfg(test)]
mod tests;

const MILLIS_PER_DAY: i64 = 24 * 60 * 60 * 1_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrunedStorageStats {
    pub deleted_requests: u64,
    pub deleted_response_chunks: u64,
    pub deleted_traces: u64,
    pub deleted_blobs: u64,
}

impl PrunedStorageStats {
    pub fn total_deleted(self) -> u64 {
        self.deleted_requests
            + self.deleted_response_chunks
            + self.deleted_traces
            + self.deleted_blobs
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct StatisticsStorage {
    pub call_count: i64,
    pub trace_count: i64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum StatisticsStorageScope {
    #[default]
    Details,
    All,
}

impl Store {
    pub async fn statistics_storage(&self) -> Result<StatisticsStorage> {
        let (call_count, trace_count) = sqlx::query_as::<_, (i64, i64)>(
            "SELECT (SELECT COUNT(*) FROM llm_calls), (SELECT COUNT(*) FROM cursor_run_traces)",
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(StatisticsStorage {
            call_count,
            trace_count,
        })
    }

    pub async fn clear_statistics_storage(&self) -> Result<StatisticsStorage> {
        self.clear_statistics(StatisticsStorageScope::Details).await
    }

    pub async fn clear_all_statistics_storage(&self) -> Result<StatisticsStorage> {
        self.clear_statistics(StatisticsStorageScope::All).await
    }

    async fn clear_statistics(&self, scope: StatisticsStorageScope) -> Result<StatisticsStorage> {
        // Finish reclaiming the files even if the settings page disconnects after deletion commits.
        let store = self.clone();
        tokio::spawn(async move { store.clear_statistics_inner(scope).await })
            .await
            .map_err(|error| Error::Store(format!("statistics cleanup task failed: {error}")))?
    }

    async fn clear_statistics_inner(
        &self,
        scope: StatisticsStorageScope,
    ) -> Result<StatisticsStorage> {
        // Conversation and trace writes resume only after deletion and compaction both finish.
        let _write = self.writes.lock().await;
        let mut transaction = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        match scope {
            StatisticsStorageScope::Details => {
                Self::clear_detail_storage_tx(&mut transaction).await?;
            }
            StatisticsStorageScope::All => {
                Self::clear_trace_artifacts_tx(&mut transaction).await?;
                sqlx::query("DELETE FROM llm_calls")
                    .execute(&mut *transaction)
                    .await?;
                sqlx::query("DELETE FROM cursor_run_traces")
                    .execute(&mut *transaction)
                    .await?;
            }
        }
        transaction.commit().await?;
        self.reclaim_storage_space().await.map_err(|error| {
            Error::Store(format!(
                "statistics records were cleared, but disk space reclamation did not finish: {error}"
            ))
        })?;
        self.statistics_storage().await
    }

    async fn reclaim_storage_space(&self) -> Result<()> {
        let mut connection = self.pool.acquire().await?;
        // VACUUM runs outside the deletion transaction; the final checkpoint also releases the WAL.
        sqlx::query("VACUUM main").execute(&mut *connection).await?;
        let (busy, _, _) =
            sqlx::query_as::<_, (i64, i64, i64)>("PRAGMA main.wal_checkpoint(TRUNCATE)")
                .fetch_one(&mut *connection)
                .await?;
        if busy != 0 {
            return Err(Error::Store(
                "database readers prevented WAL truncation; close other database readers and retry cleanup"
                    .into(),
            ));
        }
        Ok(())
    }

    async fn clear_detail_storage_tx(
        transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    ) -> Result<()> {
        sqlx::query("DELETE FROM llm_call_requests")
            .execute(&mut **transaction)
            .await?;
        sqlx::query("DELETE FROM llm_call_response_chunks")
            .execute(&mut **transaction)
            .await?;
        Self::clear_trace_artifacts_tx(transaction).await
    }

    /// Removes disposable heavy payloads older than `retention_days` while
    /// preserving all `llm_calls` summary rows (tokens, cost, latency) and
    /// active conversation checkpoints.
    pub async fn prune_expired_details(&self, retention_days: u64) -> Result<PrunedStorageStats> {
        let retention_ms = i64::try_from(retention_days)
            .unwrap_or(7)
            .saturating_mul(MILLIS_PER_DAY);
        let cutoff_ms = now_ms().saturating_sub(retention_ms);
        let stats = {
            let _write = self.writes.lock().await;
            let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
            let deleted_requests = sqlx::query(
                "DELETE FROM llm_call_requests
                 WHERE call_id IN (SELECT call_id FROM llm_calls WHERE created_at_ms < ?)",
            )
            .bind(cutoff_ms)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            let deleted_response_chunks = sqlx::query(
                "DELETE FROM llm_call_response_chunks
                 WHERE call_id IN (SELECT call_id FROM llm_calls WHERE created_at_ms < ?)",
            )
            .bind(cutoff_ms)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            sqlx::query(
                "CREATE TEMP TABLE IF NOT EXISTS prune_expired_blob_ids(
                    blob_id BLOB PRIMARY KEY
                 )",
            )
            .execute(&mut *tx)
            .await?;
            sqlx::query("DELETE FROM prune_expired_blob_ids")
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "INSERT OR IGNORE INTO prune_expired_blob_ids(blob_id)
                 SELECT a.blob_id
                 FROM cursor_run_trace_artifacts a
                 INNER JOIN cursor_run_traces t ON t.request_id = a.request_id
                 WHERE t.received_at_ms < ?",
            )
            .bind(cutoff_ms)
            .execute(&mut *tx)
            .await?;
            let deleted_traces =
                sqlx::query("DELETE FROM cursor_run_traces WHERE received_at_ms < ?")
                    .bind(cutoff_ms)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
            let deleted_blobs = sqlx::query(
                "DELETE FROM blobs
                 WHERE blob_id IN (SELECT blob_id FROM prune_expired_blob_ids)
                   AND NOT EXISTS (
                       SELECT 1 FROM cursor_run_trace_artifacts a WHERE a.blob_id = blobs.blob_id
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM blob_edges e
                       WHERE e.parent_blob_id = blobs.blob_id OR e.child_blob_id = blobs.blob_id
                   )",
            )
            .execute(&mut *tx)
            .await?
            .rows_affected();
            sqlx::query("DROP TABLE prune_expired_blob_ids")
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            PrunedStorageStats {
                deleted_requests,
                deleted_response_chunks,
                deleted_traces,
                deleted_blobs,
            }
        };
        if stats.total_deleted() > 0 {
            let _ = sqlx::query("PRAGMA main.wal_checkpoint(PASSIVE)")
                .execute(&self.pool)
                .await;
            tracing::info!(
                retention_days,
                deleted_requests = stats.deleted_requests,
                deleted_response_chunks = stats.deleted_response_chunks,
                deleted_traces = stats.deleted_traces,
                deleted_blobs = stats.deleted_blobs,
                "pruned expired SQLite detail payloads"
            );
        }
        Ok(stats)
    }

    async fn clear_trace_artifacts_tx(
        transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    ) -> Result<()> {
        sqlx::query(
            "CREATE TEMP TABLE IF NOT EXISTS clear_statistics_blob_ids(
                blob_id BLOB PRIMARY KEY
             )",
        )
        .execute(&mut **transaction)
        .await?;
        sqlx::query("DELETE FROM clear_statistics_blob_ids")
            .execute(&mut **transaction)
            .await?;
        sqlx::query(
            "INSERT OR IGNORE INTO clear_statistics_blob_ids(blob_id)
             SELECT blob_id FROM cursor_run_trace_artifacts",
        )
        .execute(&mut **transaction)
        .await?;
        sqlx::query("DELETE FROM cursor_run_trace_artifacts")
            .execute(&mut **transaction)
            .await?;
        sqlx::query(
            "DELETE FROM blobs
             WHERE blob_id IN (SELECT blob_id FROM clear_statistics_blob_ids)
               AND NOT EXISTS (
                   SELECT 1 FROM cursor_run_trace_artifacts a WHERE a.blob_id = blobs.blob_id
               )
               AND NOT EXISTS (
                   SELECT 1 FROM blob_edges e
                   WHERE e.parent_blob_id = blobs.blob_id OR e.child_blob_id = blobs.blob_id
               )",
        )
        .execute(&mut **transaction)
        .await?;
        sqlx::query("DROP TABLE clear_statistics_blob_ids")
            .execute(&mut **transaction)
            .await?;
        Ok(())
    }
}
