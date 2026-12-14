//! Restores Conversation Messages and pending Tool state from a checkpoint.
use crate::{
    cursor::{checkpoint::messages, protocol::proto::agent::v1 as pb},
    model::CanonicalMessage,
    store::BlobId,
    Error, Result,
};

use super::CheckpointBuilder;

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
    ) -> Result<Vec<CanonicalMessage>> {
        let Some(state) = state else {
            return Ok(Vec::new());
        };
        let ids = state
            .root_prompt_messages_json
            .iter()
            .map(|raw_id| BlobId::from_bytes(raw_id))
            .collect::<Result<Vec<_>>>()?;
        let fetched = self.sync.get_many(&ids).await?;
        let ids_len = ids.len();
        let decode_all = move || -> Result<Vec<CanonicalMessage>> {
            let mut messages = Vec::with_capacity(ids.len());
            for (ordinal, (id, data)) in ids.iter().zip(fetched.into_iter()).enumerate() {
                let data = data.ok_or_else(|| {
                    Error::Protocol(format!("missing message Blob {}", id.to_base64()))
                })?;
                messages.push(messages::decode(
                    &data,
                    format!("cursor-root:{}:{ordinal}", id.to_base64()),
                )?);
            }
            Ok(messages)
        };
        if ids_len >= 16 {
            tokio::task::spawn_blocking(decode_all)
                .await
                .map_err(|error| {
                    Error::Protocol(format!("checkpoint hydration task failed: {error}"))
                })?
        } else {
            decode_all()
        }
    }
}
