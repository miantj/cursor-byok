//! Enforces Conversation ownership during concurrent writes.
use std::collections::{HashMap, HashSet};

use base64::{engine::general_purpose::STANDARD, Engine};
use sha2::{Digest, Sha256};
use sqlx::{QueryBuilder, Row, Sqlite, Transaction};

use crate::{Error, Result};

use super::{now_ms, Store};

const BLOB_LOOKUP_CHUNK_SIZE: usize = 500;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BlobId([u8; 32]);

impl BlobId {
    pub fn digest(data: &[u8]) -> Self {
        Self(Sha256::digest(data).into())
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let value: [u8; 32] = bytes.try_into().map_err(|_| {
            Error::Protocol(format!("BlobID must be 32 bytes, got {}", bytes.len()))
        })?;
        Ok(Self(value))
    }

    pub fn from_base64(value: &str) -> Result<Self> {
        let decoded = STANDARD
            .decode(value)
            .map_err(|error| Error::Protocol(format!("invalid BlobID base64: {error}")))?;
        Self::from_bytes(&decoded)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
    pub fn to_base64(&self) -> String {
        STANDARD.encode(self.0)
    }
}

#[derive(Clone, Debug)]
pub struct BlobEdge {
    pub child: BlobId,
    pub field_name: String,
}

impl Store {
    pub async fn put_blob(&self, data: &[u8], edges: &[BlobEdge]) -> Result<BlobId> {
        let _write = self.writes.lock().await;
        let blob_id = BlobId::digest(data);
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        Self::put_blob_tx(&mut tx, &blob_id, data, edges).await?;
        tx.commit().await?;
        Ok(blob_id)
    }

    pub async fn put_blobs_batch(&self, blobs: &[(BlobId, &[u8])]) -> Result<()> {
        if blobs.is_empty() {
            return Ok(());
        }
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let now = now_ms();
        for (blob_id, data) in blobs {
            sqlx::query(
                "INSERT OR IGNORE INTO blobs(blob_id, data, created_at_ms) VALUES (?, ?, ?)",
            )
            .bind(blob_id.as_bytes().as_slice())
            .bind(*data)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn put_blob_tx(
        tx: &mut Transaction<'_, Sqlite>,
        blob_id: &BlobId,
        data: &[u8],
        edges: &[BlobEdge],
    ) -> Result<()> {
        sqlx::query("INSERT OR IGNORE INTO blobs(blob_id, data, created_at_ms) VALUES (?, ?, ?)")
            .bind(blob_id.as_bytes().as_slice())
            .bind(data)
            .bind(now_ms())
            .execute(&mut **tx)
            .await?;
        for edge in edges {
            sqlx::query(
                "INSERT OR IGNORE INTO blob_edges(parent_blob_id, child_blob_id, field_name) VALUES (?, ?, ?)",
            )
            .bind(blob_id.as_bytes().as_slice())
            .bind(edge.child.as_bytes().as_slice())
            .bind(&edge.field_name)
            .execute(&mut **tx)
            .await?;
        }
        Ok(())
    }

    pub async fn get_blob(&self, blob_id: &BlobId) -> Result<Option<Vec<u8>>> {
        Ok(sqlx::query("SELECT data FROM blobs WHERE blob_id = ?")
            .bind(blob_id.as_bytes().as_slice())
            .fetch_optional(&self.pool)
            .await?
            .map(|row| row.get(0)))
    }

    pub async fn get_blobs_batch(&self, blob_ids: &[BlobId]) -> Result<HashMap<BlobId, Vec<u8>>> {
        if blob_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut unique = Vec::with_capacity(blob_ids.len());
        let mut seen = HashSet::with_capacity(blob_ids.len());
        for blob_id in blob_ids {
            if seen.insert(blob_id) {
                unique.push(blob_id);
            }
        }
        let mut results = HashMap::with_capacity(unique.len());
        for chunk in unique.chunks(BLOB_LOOKUP_CHUNK_SIZE) {
            let mut query =
                QueryBuilder::<Sqlite>::new("SELECT blob_id, data FROM blobs WHERE blob_id IN (");
            let mut separated = query.separated(", ");
            for blob_id in chunk {
                separated.push_bind(blob_id.as_bytes().as_slice());
            }
            separated.push_unseparated(")");
            let rows = query.build().fetch_all(&self.pool).await?;
            for row in rows {
                let id = BlobId::from_bytes(row.get::<Vec<u8>, _>(0).as_slice())?;
                let data: Vec<u8> = row.get(1);
                results.insert(id, data);
            }
        }
        Ok(results)
    }

    pub async fn blob_closure(&self, roots: &[BlobId]) -> Result<Vec<BlobId>> {
        let mut seen = std::collections::HashSet::new();
        let mut stack = roots.to_vec();
        while let Some(id) = stack.pop() {
            if !seen.insert(id.clone()) {
                continue;
            }
            let rows = sqlx::query("SELECT child_blob_id FROM blob_edges WHERE parent_blob_id = ?")
                .bind(id.as_bytes().as_slice())
                .fetch_all(&self.pool)
                .await?;
            for row in rows {
                stack.push(BlobId::from_bytes(row.get::<Vec<u8>, _>(0).as_slice())?);
            }
        }
        let mut closure: Vec<_> = seen.into_iter().collect();
        closure.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
        Ok(closure)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn get_blobs_batch_fetches_across_chunks_and_deduplicates() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("cas.db").display()
        ))
        .await
        .unwrap();

        let payloads: Vec<Vec<u8>> = (0..520)
            .map(|index| format!("blob-payload-{index}").into_bytes())
            .collect();
        let entries: Vec<(BlobId, &[u8])> = payloads
            .iter()
            .map(|payload| (BlobId::digest(payload), payload.as_slice()))
            .collect();
        store.put_blobs_batch(&entries).await.unwrap();

        let missing = BlobId::digest(b"never-stored");
        let mut requested: Vec<BlobId> = entries.iter().map(|(id, _)| id.clone()).collect();
        requested.push(entries[0].0.clone());
        requested.push(missing.clone());

        let found = store.get_blobs_batch(&requested).await.unwrap();
        assert_eq!(found.len(), payloads.len());
        assert!(!found.contains_key(&missing));
        for (id, payload) in &entries {
            assert_eq!(found.get(id).map(Vec::as_slice), Some(*payload));
        }
    }
}
