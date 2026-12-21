//! Initializes and configures SQLite storage.
use std::{
    collections::VecDeque,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use parking_lot::Mutex;
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    SqlitePool,
};

use crate::{
    model::{CanonicalMessage, CheckpointId},
    Result,
};

use super::{migrations, writer::WriteCoordinator};

const CHECKPOINT_CACHE_CAPACITY: usize = 32;

/// Messages are shared across checkpoints so consecutive checkpoints of a
/// conversation keep one copy of their shared prefix instead of duplicating it.
pub(crate) type SharedMessages = Arc<[Arc<CanonicalMessage>]>;
type CheckpointCacheEntry = (CheckpointId, SharedMessages);

pub(crate) fn shared_messages(
    messages: impl IntoIterator<Item = CanonicalMessage>,
) -> SharedMessages {
    messages.into_iter().map(Arc::new).collect()
}

#[derive(Clone, Default)]
pub(crate) struct CheckpointCache {
    entries: Arc<Mutex<VecDeque<CheckpointCacheEntry>>>,
}

impl CheckpointCache {
    pub(crate) fn get(&self, id: CheckpointId) -> Option<SharedMessages> {
        let mut entries = self.entries.lock();
        let position = entries.iter().position(|(key, _)| *key == id)?;
        let entry = entries.remove(position)?;
        let messages = entry.1.clone();
        entries.push_front(entry);
        Some(messages)
    }

    pub(crate) fn put(&self, id: CheckpointId, messages: SharedMessages) {
        let mut entries = self.entries.lock();
        if let Some(position) = entries.iter().position(|(key, _)| *key == id) {
            entries.remove(position);
        }
        entries.push_front((id, messages));
        while entries.len() > CHECKPOINT_CACHE_CAPACITY {
            entries.pop_back();
        }
    }

    pub(crate) fn put_extended(
        &self,
        id: CheckpointId,
        base: &SharedMessages,
        additions: impl IntoIterator<Item = CanonicalMessage>,
    ) {
        let messages: SharedMessages = base
            .iter()
            .cloned()
            .chain(additions.into_iter().map(Arc::new))
            .collect();
        self.put(id, messages);
    }
}

#[derive(Clone)]
pub struct Store {
    pub(crate) pool: SqlitePool,
    pub(crate) writes: WriteCoordinator,
    pub(crate) checkpoint_cache: CheckpointCache,
}

impl Store {
    pub async fn connect(database_url: &str) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(database_url)?
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .pragma("cache_size", "-64000")
            .pragma("temp_store", "MEMORY")
            .pragma("mmap_size", "134217728")
            .busy_timeout(Duration::from_secs(5));
        let database_path = options.get_filename().to_owned();
        let pool = SqlitePoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await?;
        migrations::run(&pool, &database_path).await?;
        let store = Self {
            pool,
            writes: WriteCoordinator::default(),
            checkpoint_cache: CheckpointCache::default(),
        };
        store.fail_abandoned_runs().await?;
        Ok(store)
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
