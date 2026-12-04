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
        let fetched = futures_util::future::try_join_all(ids.iter().map(|id| async move {
            self.sync
                .get(id)
                .await?
                .ok_or_else(|| Error::Protocol(format!("missing message Blob {}", id.to_base64())))
        }))
        .await?;
        let mut messages = Vec::with_capacity(ids.len());
        for (ordinal, (id, data)) in ids.iter().zip(fetched.iter()).enumerate() {
            messages.push(messages::decode(
                data,
                format!("cursor-root:{}:{ordinal}", id.to_base64()),
            )?);
        }
        Ok(messages)
    }
}
