//! Restores Conversation Messages and pending Tool state from a checkpoint.
use std::sync::Arc;

use crate::{
    cursor::{checkpoint::messages, protocol::proto::agent::v1 as pb},
    model::CanonicalMessage,
    store::BlobId,
    Error, Result,
};

use super::CheckpointBuilder;

struct DecodedHydrationEntry {
    ordinal: usize,
    id: BlobId,
    byte_count: usize,
    message: Arc<CanonicalMessage>,
}

impl CheckpointBuilder {
    pub async fn import_prefetched(&self, blobs: &[pb::PreFetchedBlob]) -> Result<()> {
        if blobs.is_empty() {
            return Ok(());
        }
        let mut verified = Vec::with_capacity(blobs.len());
        for blob in blobs {
            let expected = BlobId::from_bytes(&blob.id)?;
            if BlobId::digest(&blob.value) != expected {
                return Err(Error::Protocol(format!(
                    "prefetched Blob hash mismatch: {}",
                    expected.to_base64()
                )));
            }
            verified.push((expected, blob.value.as_slice()));
        }
        self.store.put_blobs_batch(&verified).await
    }

    pub async fn hydrate_messages(
        &self,
        state: Option<&pb::ConversationStateStructure>,
    ) -> Result<Vec<Arc<CanonicalMessage>>> {
        let Some(state) = state else {
            return Ok(Vec::new());
        };
        let ids = state
            .root_prompt_messages_json
            .iter()
            .map(|raw_id| BlobId::from_bytes(raw_id))
            .collect::<Result<Vec<_>>>()?;
        let mut slots: Vec<Option<Arc<CanonicalMessage>>> = Vec::with_capacity(ids.len());
        let mut missing: Vec<(usize, BlobId)> = Vec::new();
        for (ordinal, id) in ids.into_iter().enumerate() {
            if let Some((cached, byte_count)) = self.store.decoded_blob_cache.get(&id, ordinal) {
                self.sync.trace_local_get(&id, byte_count);
                slots.push(Some(cached));
                continue;
            }
            slots.push(None);
            missing.push((ordinal, id));
        }

        if !missing.is_empty() {
            let missing_ids: Vec<BlobId> = missing.iter().map(|(_, id)| id.clone()).collect();
            let fetched = self.sync.get_many(&missing_ids).await?;
            let missing_len = missing.len();
            let decode_missing = move || -> Result<Vec<DecodedHydrationEntry>> {
                let mut decoded = Vec::with_capacity(missing.len());
                for ((ordinal, id), data) in missing.into_iter().zip(fetched.into_iter()) {
                    let data = data.ok_or_else(|| {
                        Error::Protocol(format!("missing message Blob {}", id.to_base64()))
                    })?;
                    let byte_count = data.len();
                    let message = messages::decode(
                        &data,
                        format!("cursor-root:{}:{ordinal}", id.to_base64()),
                    )?;
                    decoded.push(DecodedHydrationEntry {
                        ordinal,
                        id,
                        byte_count,
                        message: Arc::new(message),
                    });
                }
                Ok(decoded)
            };
            let decoded = if missing_len >= 16 {
                tokio::task::spawn_blocking(decode_missing)
                    .await
                    .map_err(|error| {
                        Error::Protocol(format!("checkpoint hydration task failed: {error}"))
                    })??
            } else {
                decode_missing()?
            };
            for entry in decoded {
                self.store.decoded_blob_cache.put(
                    entry.id,
                    entry.ordinal,
                    entry.byte_count,
                    entry.message.clone(),
                );
                slots[entry.ordinal] = Some(entry.message);
            }
        }

        Ok(slots
            .into_iter()
            .map(|slot| slot.expect("every hydrated message slot is populated"))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cursor::{
            services::{blob_sync::BlobSynchronizer, observability::CursorTraceService},
            transport::{OutputHub, TransportHandle},
        },
        model::{Origin, Role},
        store::Store,
    };

    #[tokio::test]
    async fn hydrate_messages_caches_immutable_blobs_and_preserves_ordinal_identity() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            dir.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let raw = br#"{"role":"user","content":"hello"}"#;
        let blob_id = store.put_blob(raw, &[]).await.unwrap();

        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let trace = CursorTraceService::new(store.clone()).recorder("req-hydrate-cache");
        let handle = TransportHandle::new(
            "req-hydrate-cache".into(),
            tx,
            Arc::new(OutputHub::default()),
            trace,
        );
        let sync = BlobSynchronizer::new("req-hydrate-cache".into(), store.clone(), handle);
        let builder = CheckpointBuilder::new(store.clone(), sync, None);

        let state = pb::ConversationStateStructure {
            root_prompt_messages_json: vec![
                blob_id.as_bytes().to_vec(),
                blob_id.as_bytes().to_vec(),
            ],
            ..Default::default()
        };

        let first = builder.hydrate_messages(Some(&state)).await.unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].role, Role::User);
        assert_eq!(first[0].origin, Origin::User);
        assert_ne!(
            first[0].message_id, first[1].message_id,
            "same BlobId at different ordinals must preserve distinct internal ids"
        );
        assert!(first[0].message_id.ends_with(":0"));
        assert!(first[1].message_id.ends_with(":1"));

        // Remove underlying SQLite blob to prove second hydration is served from decoded cache.
        sqlx::query("DELETE FROM blobs WHERE blob_id = ?")
            .bind(blob_id.as_bytes().as_slice())
            .execute(store.pool())
            .await
            .unwrap();

        let second = builder.hydrate_messages(Some(&state)).await.unwrap();
        assert_eq!(second, first);
    }
}
