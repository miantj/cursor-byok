//! Initializes and configures SQLite storage.
use std::{
    collections::{HashMap, VecDeque},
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

use super::{cas::BlobId, migrations, writer::WriteCoordinator};

const CHECKPOINT_CACHE_CAPACITY: usize = 32;
const DECODED_BLOB_CACHE_CAPACITY: usize = 2_048;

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

#[derive(Default)]
struct DecodedBlobCacheInner {
    tick: u64,
    entries: HashMap<(BlobId, usize), (u64, usize, Arc<CanonicalMessage>)>,
}

/// Caches decoded immutable Cursor message blobs keyed by `(BlobId, ordinal)`
/// because `messages::decode` is a pure function of `(blob bytes, BlobId, ordinal)`.
#[derive(Clone, Default)]
pub(crate) struct DecodedBlobCache {
    inner: Arc<Mutex<DecodedBlobCacheInner>>,
}

impl DecodedBlobCache {
    pub(crate) fn get(
        &self,
        blob_id: &BlobId,
        ordinal: usize,
    ) -> Option<(Arc<CanonicalMessage>, usize)> {
        let mut inner = self.inner.lock();
        let next_tick = inner.tick.wrapping_add(1);
        let entry = inner.entries.get_mut(&(blob_id.clone(), ordinal))?;
        entry.0 = next_tick;
        let byte_count = entry.1;
        let message = entry.2.clone();
        inner.tick = next_tick;
        Some((message, byte_count))
    }

    pub(crate) fn put(
        &self,
        blob_id: BlobId,
        ordinal: usize,
        byte_count: usize,
        message: Arc<CanonicalMessage>,
    ) {
        let mut inner = self.inner.lock();
        inner.tick = inner.tick.wrapping_add(1);
        let tick = inner.tick;
        inner
            .entries
            .insert((blob_id, ordinal), (tick, byte_count, message));
        if inner.entries.len() > DECODED_BLOB_CACHE_CAPACITY {
            let mut ticks: Vec<u64> = inner.entries.values().map(|(used, _, _)| *used).collect();
            let target = DECODED_BLOB_CACHE_CAPACITY / 2;
            let (_, threshold, _) = ticks.select_nth_unstable(target);
            let cutoff = *threshold;
            inner.entries.retain(|_, (used, _, _)| *used > cutoff);
        }
    }
}

#[derive(Clone)]
pub struct Store {
    pub(crate) pool: SqlitePool,
    pub(crate) writes: WriteCoordinator,
    pub(crate) checkpoint_cache: CheckpointCache,
    pub(crate) decoded_blob_cache: DecodedBlobCache,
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
            decoded_blob_cache: DecodedBlobCache::default(),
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
