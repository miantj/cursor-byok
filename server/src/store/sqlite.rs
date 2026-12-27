//! Initializes and configures SQLite storage.
use std::{
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    SqlitePool,
};

use crate::Result;

use super::{migrations, writer::WriteCoordinator};

#[derive(Clone)]
pub struct Store {
    pub(crate) pool: SqlitePool,
    pub(crate) writes: WriteCoordinator,
    pub(crate) detailed_logging: Arc<AtomicBool>,
}

pub(super) const RECLAIM_KEY: &str = "vacuum_after_0011";

impl Store {
    pub async fn connect(database_url: &str) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(database_url)?
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .pragma("cache_size", "-16000")
            .pragma("temp_store", "MEMORY")
            .pragma("mmap_size", "33554432")
            .busy_timeout(Duration::from_secs(5));
        let database_path = options.get_filename().to_owned();
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await?;
        migrations::run(&pool, &database_path).await?;
        if sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM service_settings WHERE setting_key = ?)",
        )
        .bind(RECLAIM_KEY)
        .fetch_one(&pool)
        .await?
        {
            reclaim_after_migration(&pool, &database_path).await;
        }
        let detailed_logging = sqlx::query_scalar::<_, String>(
            "SELECT value_json FROM service_settings WHERE setting_key = 'llm_detailed_logging'",
        )
        .fetch_optional(&pool)
        .await?
        .and_then(|value| serde_json::from_str::<bool>(&value).ok())
        .unwrap_or(false);
        let store = Self {
            pool,
            writes: WriteCoordinator::default(),
            detailed_logging: Arc::new(AtomicBool::new(detailed_logging)),
        };
        store.fail_abandoned_active_records().await?;
        Ok(store)
    }

    pub fn detailed_logging_cached(&self) -> bool {
        self.detailed_logging.load(Ordering::Acquire)
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    async fn fail_abandoned_active_records(&self) -> Result<()> {
        let _write = self.writes.lock().await;
        let now = now_ms();
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(
            "UPDATE llm_calls SET status = 'error', finished_at_ms = ?,
             duration_ms = MAX(0, ? - created_at_ms),
             error_kind = 'process',
             error_message = 'server stopped while the call was still active'
             WHERE status = 'running'",
        )
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE cursor_run_traces SET status = 'error', finished_at_ms = ?,
             error_message = 'server stopped while the Cursor request was still active'
             WHERE status = 'running'",
        )
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn reclaim_after_migration(pool: &SqlitePool, database_path: &std::path::Path) {
    let before_bytes = std::fs::metadata(database_path)
        .map(|meta| meta.len())
        .unwrap_or(0);
    let result: std::result::Result<(), sqlx::Error> = async {
        let mut connection = pool.acquire().await?;
        sqlx::query("VACUUM main").execute(&mut *connection).await?;
        let busy = sqlx::query_scalar::<_, i64>("PRAGMA main.wal_checkpoint(TRUNCATE)")
            .fetch_one(&mut *connection)
            .await?;
        if busy != 0 {
            return Err(sqlx::Error::Protocol("WAL checkpoint busy".into()));
        }
        sqlx::query("DELETE FROM service_settings WHERE setting_key = ?")
            .bind(RECLAIM_KEY)
            .execute(&mut *connection)
            .await?;
        Ok(())
    }
    .await;
    match result {
        Ok(()) => {
            let after_bytes = std::fs::metadata(database_path)
                .map(|meta| meta.len())
                .unwrap_or(0);
            tracing::info!(
                before_bytes,
                after_bytes,
                "reclaimed SQLite storage after dropping legacy agent tables"
            );
        }
        Err(error) => {
            tracing::warn!(
                %error,
                "failed to reclaim SQLite storage after dropping legacy agent tables"
            );
        }
    }
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{NewLlmCall, ProviderType};

    #[tokio::test]
    async fn failed_vacuum_retries_on_reopen_and_clears_pending_work() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let url = format!("sqlite://{}", path.display());
        let store = Store::connect(&url).await.unwrap();
        let pending =
            "SELECT count(*) FROM service_settings WHERE setting_key = 'vacuum_after_0011'";
        assert_eq!(
            sqlx::query_scalar::<_, i64>(pending)
                .fetch_one(store.pool())
                .await
                .unwrap(),
            0
        );
        sqlx::query("INSERT INTO service_settings VALUES ('vacuum_after_0011','true',1)")
            .execute(store.pool())
            .await
            .unwrap();
        store.pool.close().await;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        // SQLite rejects a real VACUUM on a read-only connection.
        sqlx::query("PRAGMA query_only = ON")
            .execute(&pool)
            .await
            .unwrap();
        reclaim_after_migration(&pool, &path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>(pending)
                .fetch_one(&pool)
                .await
                .unwrap(),
            1
        );
        pool.close().await;
        let reopened = Store::connect(&url).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>(pending)
                .fetch_one(reopened.pool())
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn connecting_fails_active_calls_and_traces_left_by_a_stopped_process() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", directory.path().join("test.db").display());
        let store = Store::connect(&url).await.unwrap();
        for (request_id, status) in [("abandoned", "running"), ("done", "completed")] {
            sqlx::query(
                "INSERT INTO cursor_run_traces (request_id, route, status, received_at_ms)
                 VALUES (?, 'cursor_official', ?, 1)",
            )
            .bind(request_id)
            .bind(status)
            .execute(store.pool())
            .await
            .unwrap();
        }
        store
            .start_llm_call(&NewLlmCall {
                call_id: "abandoned-call".into(),
                run_id: "run".into(),
                conversation_id: "conv".into(),
                provider_call_index: 0,
                model_hash: "m".into(),
                provider_type: ProviderType::OpenAiChat,
                provider_url: "https://example.invalid".into(),
                request_type: ProviderType::OpenAiChat,
                request_url: "https://example.invalid/chat/completions".into(),
                model_id: "test".into(),
                display_name: "Test".into(),
                reasoning_effort: None,
                fast: false,
                message_count: 1,
                tool_count: 0,
                detailed: false,
            })
            .await
            .unwrap();
        store.pool().close().await;

        let store = Store::connect(&url).await.unwrap();
        let abandoned = store.cursor_trace("abandoned").await.unwrap().unwrap();
        assert_eq!(abandoned.status, "error");
        assert_eq!(
            abandoned.error_message.as_deref(),
            Some("server stopped while the Cursor request was still active")
        );
        assert!(abandoned.finished_at_ms.is_some());
        assert_eq!(
            store.cursor_trace("done").await.unwrap().unwrap().status,
            "completed"
        );
        let call = store.llm_call("abandoned-call").await.unwrap().unwrap();
        assert_eq!(call.status, "error");
        assert_eq!(call.error_kind.as_deref(), Some("process"));
        assert!(call.finished_at_ms.is_some());
    }
}
