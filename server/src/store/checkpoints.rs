//! Persists immutable internal Conversation checkpoints.
use std::sync::Arc;

use sha2::{Digest, Sha256};
use sqlx::{Sqlite, Transaction};

use crate::{
    model::{
        project_messages, CanonicalMessage, CheckpointId, ConversationId, ProjectedContent,
        ProjectedMessage, Role, RunId,
    },
    Error, Result,
};

use super::{
    now_ms,
    sqlite::{shared_messages, SharedMessages},
    Store,
};

impl Store {
    pub async fn ensure_conversation(
        &self,
        conversation_id: &ConversationId,
    ) -> Result<CheckpointId> {
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let checkpoint = Self::ensure_conversation_tx(&mut tx, conversation_id).await?;
        tx.commit().await?;
        Ok(checkpoint)
    }

    pub async fn load_checkpoint_messages(
        &self,
        checkpoint_id: CheckpointId,
    ) -> Result<Vec<CanonicalMessage>> {
        let messages = self.load_checkpoint_messages_shared(checkpoint_id).await?;
        Ok(messages
            .iter()
            .map(|message| message.as_ref().clone())
            .collect())
    }

    pub(crate) async fn load_checkpoint_messages_shared(
        &self,
        checkpoint_id: CheckpointId,
    ) -> Result<SharedMessages> {
        if let Some(cached) = self.checkpoint_cache.get(checkpoint_id) {
            return Ok(cached);
        }
        let mut tx = self.pool.begin().await?;
        let messages = Self::load_checkpoint_messages_tx(&mut tx, checkpoint_id.0).await?;
        tx.commit().await?;
        let shared = shared_messages(messages);
        self.checkpoint_cache.put(checkpoint_id, shared.clone());
        Ok(shared)
    }

    async fn load_checkpoint_messages_shared_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        checkpoint_id: CheckpointId,
    ) -> Result<SharedMessages> {
        if let Some(cached) = self.checkpoint_cache.get(checkpoint_id) {
            return Ok(cached);
        }
        let messages = Self::load_checkpoint_messages_tx(tx, checkpoint_id.0).await?;
        Ok(shared_messages(messages))
    }

    pub async fn load_current_messages(
        &self,
        conversation_id: &ConversationId,
    ) -> Result<Vec<CanonicalMessage>> {
        let Some(checkpoint_id) = sqlx::query_scalar::<_, i64>(
            "SELECT current_checkpoint_id FROM conversations WHERE conversation_id = ?",
        )
        .bind(conversation_id.as_str())
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(Vec::new());
        };
        self.load_checkpoint_messages(CheckpointId(checkpoint_id))
            .await
    }

    pub async fn match_checkpoint_prefix(
        &self,
        conversation_id: &ConversationId,
        base_checkpoint_id: CheckpointId,
        additions: &[CanonicalMessage],
    ) -> Result<(CheckpointId, usize)> {
        let mut checkpoint = base_checkpoint_id;
        let base = self.load_checkpoint_messages_shared(checkpoint).await?;
        let mut messages: Vec<&CanonicalMessage> = base.iter().map(Arc::as_ref).collect();
        let mut hasher = Sha256::new();
        for message in &messages {
            hash_message(&mut hasher, message)?;
        }
        for (index, addition) in additions.iter().enumerate() {
            messages.push(addition);
            hash_message(&mut hasher, addition)?;
            let digest: [u8; 32] = hasher.clone().finalize().into();
            let child = sqlx::query_scalar::<_, i64>(
                "SELECT checkpoint_id FROM conversation_checkpoints
                 WHERE conversation_id = ? AND parent_checkpoint_id = ? AND state_digest = ?",
            )
            .bind(conversation_id.as_str())
            .bind(checkpoint.0)
            .bind(digest.as_slice())
            .fetch_optional(&self.pool)
            .await?
            .map(CheckpointId);
            let Some(child) = child else {
                return Ok((checkpoint, index));
            };
            let child_messages = self.load_checkpoint_messages_shared(child).await?;
            if child_messages.len() != messages.len()
                || !child_messages
                    .iter()
                    .zip(messages.iter())
                    .all(|(left, right)| left.as_ref() == *right)
            {
                return Ok((checkpoint, index));
            }
            checkpoint = child;
        }
        Ok((checkpoint, additions.len()))
    }

    pub async fn import_checkpoint(
        &self,
        conversation_id: &ConversationId,
        messages: &[CanonicalMessage],
    ) -> Result<CheckpointId> {
        self.import_checkpoint_shared(conversation_id, shared_messages(messages.iter().cloned()))
            .await
    }

    pub(crate) async fn import_checkpoint_shared(
        &self,
        conversation_id: &ConversationId,
        messages: SharedMessages,
    ) -> Result<CheckpointId> {
        let digest = message_digest_shared(messages.clone(), Vec::new()).await?;
        if let Some(existing) = sqlx::query_scalar::<_, i64>(
            "SELECT checkpoint_id FROM conversation_checkpoints
             WHERE conversation_id = ? AND state_digest = ?",
        )
        .bind(conversation_id.as_str())
        .bind(digest.as_slice())
        .fetch_optional(&self.pool)
        .await?
        {
            let checkpoint = CheckpointId(existing);
            if self.checkpoint_cache.get(checkpoint).is_none() {
                self.checkpoint_cache.put(checkpoint, messages);
            }
            return Ok(checkpoint);
        }
        // Warm the current checkpoint outside the global write lock so the
        // write transaction does not hold SQLite exclusively during recursive
        // lineage reads and JSON deserialization.
        if let Some(current_id) = sqlx::query_scalar::<_, i64>(
            "SELECT current_checkpoint_id FROM conversations
             WHERE conversation_id = ? AND current_checkpoint_id IS NOT NULL",
        )
        .bind(conversation_id.as_str())
        .fetch_optional(&self.pool)
        .await?
        {
            let _ = self
                .load_checkpoint_messages_shared(CheckpointId(current_id))
                .await?;
        }
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let current = Self::ensure_conversation_tx(&mut tx, conversation_id).await?;
        if let Some(existing) = sqlx::query_scalar::<_, i64>(
            "SELECT checkpoint_id FROM conversation_checkpoints
             WHERE conversation_id = ? AND state_digest = ?",
        )
        .bind(conversation_id.as_str())
        .bind(digest.as_slice())
        .fetch_optional(&mut *tx)
        .await?
        {
            tx.commit().await?;
            return Ok(CheckpointId(existing));
        }

        let current_messages = self
            .load_checkpoint_messages_shared_tx(&mut tx, current)
            .await?;
        if let Some(suffix_start) = projected_extension_start(&messages, &current_messages) {
            if suffix_start == messages.len() {
                tx.commit().await?;
                return Ok(current);
            }
            let additions: Vec<CanonicalMessage> = messages[suffix_start..]
                .iter()
                .map(|message| message.as_ref().clone())
                .collect();
            let extended_digest =
                message_digest_shared(current_messages.clone(), additions.clone()).await?;
            if let Some(existing) = sqlx::query_scalar::<_, i64>(
                "SELECT checkpoint_id FROM conversation_checkpoints
                 WHERE conversation_id = ? AND state_digest = ?",
            )
            .bind(conversation_id.as_str())
            .bind(extended_digest.as_slice())
            .fetch_optional(&mut *tx)
            .await?
            {
                tx.commit().await?;
                return Ok(CheckpointId(existing));
            }
            let checkpoint = Self::insert_checkpoint_tx(
                &mut tx,
                conversation_id,
                current,
                &additions,
                extended_digest,
            )
            .await?;
            tx.commit().await?;
            self.checkpoint_cache.put_extended(
                checkpoint,
                &current_messages,
                additions.into_iter(),
            );
            return Ok(checkpoint);
        }

        let root: i64 = sqlx::query_scalar(
            "SELECT checkpoint_id FROM conversation_checkpoints
             WHERE conversation_id = ? AND parent_checkpoint_id IS NULL",
        )
        .bind(conversation_id.as_str())
        .fetch_one(&mut *tx)
        .await?;
        let additions: Vec<CanonicalMessage> = messages
            .iter()
            .map(|message| message.as_ref().clone())
            .collect();
        let checkpoint = Self::insert_checkpoint_tx(
            &mut tx,
            conversation_id,
            CheckpointId(root),
            &additions,
            digest,
        )
        .await?;
        tx.commit().await?;
        self.checkpoint_cache.put(checkpoint, messages);
        Ok(checkpoint)
    }

    pub async fn append_checkpoint(
        &self,
        conversation_id: &ConversationId,
        run_id: &RunId,
        expected: CheckpointId,
        additions: &[CanonicalMessage],
    ) -> Result<CheckpointId> {
        if additions.is_empty() {
            return Ok(expected);
        }
        let base = self.load_checkpoint_messages_shared(expected).await?;
        let digest = message_digest_shared(base.clone(), additions.to_vec()).await?;
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let checkpoint = Self::append_checkpoint_with_digest_tx(
            &mut tx,
            conversation_id,
            run_id,
            expected,
            additions,
            digest,
        )
        .await?;
        tx.commit().await?;
        self.checkpoint_cache
            .put_extended(checkpoint, &base, additions.iter().cloned());
        Ok(checkpoint)
    }

    pub async fn replace_checkpoint(
        &self,
        conversation_id: &ConversationId,
        run_id: &RunId,
        expected: CheckpointId,
        messages: &[CanonicalMessage],
    ) -> Result<CheckpointId> {
        let digest = message_digest(messages)?;
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        Self::require_active_head_tx(&mut tx, conversation_id, run_id, expected).await?;
        let root: i64 = sqlx::query_scalar(
            "SELECT checkpoint_id FROM conversation_checkpoints
             WHERE conversation_id = ? AND parent_checkpoint_id IS NULL",
        )
        .bind(conversation_id.as_str())
        .fetch_one(&mut *tx)
        .await?;
        let checkpoint = Self::insert_checkpoint_tx(
            &mut tx,
            conversation_id,
            CheckpointId(root),
            messages,
            digest,
        )
        .await?;
        let updated = sqlx::query(
            "UPDATE conversations SET current_checkpoint_id = ?, updated_at_ms = ?
             WHERE conversation_id = ? AND current_checkpoint_id = ? AND active_run_id = ?",
        )
        .bind(checkpoint.0)
        .bind(now_ms())
        .bind(conversation_id.as_str())
        .bind(expected.0)
        .bind(run_id.as_str())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if updated != 1 {
            return Err(Error::Store(format!(
                "lost active ownership while replacing checkpoint for run {run_id}"
            )));
        }
        sqlx::query("UPDATE runs SET head_checkpoint_id = ?, updated_at_ms = ? WHERE run_id = ?")
            .bind(checkpoint.0)
            .bind(now_ms())
            .bind(run_id.as_str())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.checkpoint_cache
            .put(checkpoint, shared_messages(messages.iter().cloned()));
        Ok(checkpoint)
    }

    pub async fn append_message_once(
        &self,
        conversation_id: &ConversationId,
        run_id: &RunId,
        expected: CheckpointId,
        message: &CanonicalMessage,
    ) -> Result<(CheckpointId, bool)> {
        let base = self.load_checkpoint_messages_shared(expected).await?;
        if let Some(existing) = base.iter().find(|existing| {
            existing.message_id == message.message_id
                || message.runtime_event_id.is_some()
                    && existing.runtime_event_id == message.runtime_event_id
        }) {
            return if existing.as_ref() == message {
                Ok((expected, false))
            } else {
                Err(Error::Store(format!(
                    "message id or runtime event reused with different content: {}",
                    message.message_id
                )))
            };
        }
        let digest = message_digest_shared(base.clone(), vec![message.clone()]).await?;
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let checkpoint = Self::append_checkpoint_with_digest_tx(
            &mut tx,
            conversation_id,
            run_id,
            expected,
            std::slice::from_ref(message),
            digest,
        )
        .await?;
        tx.commit().await?;
        self.checkpoint_cache
            .put_extended(checkpoint, &base, std::iter::once(message.clone()));
        Ok((checkpoint, true))
    }

    pub(crate) async fn append_checkpoint_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        conversation_id: &ConversationId,
        run_id: &RunId,
        expected: CheckpointId,
        additions: &[CanonicalMessage],
    ) -> Result<(CheckpointId, SharedMessages)> {
        let base = self
            .load_checkpoint_messages_shared_tx(tx, expected)
            .await?;
        let digest = message_digest_iter(base.iter().map(Arc::as_ref).chain(additions))?;
        let checkpoint = Self::append_checkpoint_with_digest_tx(
            tx,
            conversation_id,
            run_id,
            expected,
            additions,
            digest,
        )
        .await?;
        Ok((checkpoint, base))
    }

    async fn append_checkpoint_with_digest_tx(
        tx: &mut Transaction<'_, Sqlite>,
        conversation_id: &ConversationId,
        run_id: &RunId,
        expected: CheckpointId,
        additions: &[CanonicalMessage],
        digest: [u8; 32],
    ) -> Result<CheckpointId> {
        Self::require_active_head_tx(tx, conversation_id, run_id, expected).await?;
        if sqlx::query_scalar::<_, i64>(
            "SELECT checkpoint_id FROM conversation_checkpoints
             WHERE conversation_id = ? AND state_digest = ?",
        )
        .bind(conversation_id.as_str())
        .bind(digest.as_slice())
        .fetch_optional(&mut **tx)
        .await?
        .is_some()
        {
            return Err(Error::Store(
                "active append would reuse an existing checkpoint instead of creating a child"
                    .into(),
            ));
        }
        let checkpoint =
            Self::insert_checkpoint_tx(tx, conversation_id, expected, additions, digest).await?;
        let updated = sqlx::query(
            "UPDATE conversations SET current_checkpoint_id = ?, updated_at_ms = ?
             WHERE conversation_id = ? AND current_checkpoint_id = ? AND active_run_id = ?",
        )
        .bind(checkpoint.0)
        .bind(now_ms())
        .bind(conversation_id.as_str())
        .bind(expected.0)
        .bind(run_id.as_str())
        .execute(&mut **tx)
        .await?
        .rows_affected();
        if updated != 1 {
            return Err(Error::Store(format!(
                "lost active ownership while appending checkpoint for run {run_id}"
            )));
        }
        sqlx::query("UPDATE runs SET head_checkpoint_id = ?, updated_at_ms = ? WHERE run_id = ?")
            .bind(checkpoint.0)
            .bind(now_ms())
            .bind(run_id.as_str())
            .execute(&mut **tx)
            .await?;
        Ok(checkpoint)
    }

    async fn insert_checkpoint_tx(
        tx: &mut Transaction<'_, Sqlite>,
        conversation_id: &ConversationId,
        parent: CheckpointId,
        additions: &[CanonicalMessage],
        digest: [u8; 32],
    ) -> Result<CheckpointId> {
        for message in additions {
            Self::put_message_tx(tx, conversation_id, message).await?;
        }
        let checkpoint = sqlx::query(
            "INSERT INTO conversation_checkpoints
             (conversation_id, parent_checkpoint_id, state_digest, created_at_ms)
             VALUES (?, ?, ?, ?)",
        )
        .bind(conversation_id.as_str())
        .bind(parent.0)
        .bind(digest.as_slice())
        .bind(now_ms())
        .execute(&mut **tx)
        .await?
        .last_insert_rowid();
        for (ordinal, message) in additions.iter().enumerate() {
            sqlx::query(
                "INSERT INTO checkpoint_messages(checkpoint_id, ordinal, conversation_id, message_id)
                 VALUES (?, ?, ?, ?)",
            )
            .bind(checkpoint)
            .bind(ordinal as i64)
            .bind(conversation_id.as_str())
            .bind(&message.message_id)
            .execute(&mut **tx)
            .await?;
        }
        Ok(CheckpointId(checkpoint))
    }
}

const DIGEST_SPAWN_BLOCKING_THRESHOLD: usize = 16;

async fn message_digest_shared(
    base: SharedMessages,
    additions: Vec<CanonicalMessage>,
) -> Result<[u8; 32]> {
    let total = base.len() + additions.len();
    let compute = move || message_digest_iter(base.iter().map(Arc::as_ref).chain(&additions));
    if total >= DIGEST_SPAWN_BLOCKING_THRESHOLD {
        tokio::task::spawn_blocking(compute)
            .await
            .map_err(|error| Error::Store(format!("checkpoint digest task failed: {error}")))?
    } else {
        compute()
    }
}

pub(crate) fn message_digest(messages: &[CanonicalMessage]) -> Result<[u8; 32]> {
    message_digest_iter(messages.iter())
}

fn hash_message(hasher: &mut Sha256, message: &CanonicalMessage) -> Result<()> {
    let bytes = serde_json::to_vec(message)?;
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
    Ok(())
}

fn message_digest_iter<'a>(
    messages: impl IntoIterator<Item = &'a CanonicalMessage>,
) -> Result<[u8; 32]> {
    let mut hasher = Sha256::new();
    for message in messages {
        hash_message(&mut hasher, message)?;
    }
    Ok(hasher.finalize().into())
}

fn projected_extension_start(
    incoming: &[Arc<CanonicalMessage>],
    current: &[Arc<CanonicalMessage>],
) -> Option<usize> {
    if incoming.len() >= current.len()
        && incoming
            .iter()
            .zip(current.iter())
            .all(|(left, right)| left.as_ref() == right.as_ref())
    {
        return Some(current.len());
    }
    if current.is_empty() {
        return None;
    }
    let incoming_canonical: Vec<CanonicalMessage> = incoming
        .iter()
        .map(|message| message.as_ref().clone())
        .collect();
    let current_canonical: Vec<CanonicalMessage> = current
        .iter()
        .map(|message| message.as_ref().clone())
        .collect();
    let incoming_projected = project_messages(&incoming_canonical).ok()?;
    let current_projected = project_messages(&current_canonical).ok()?;
    if incoming_projected.len() < current_projected.len() {
        return None;
    }
    if !incoming_projected
        .iter()
        .zip(current_projected.iter())
        .all(|(left, right)| projected_messages_equivalent(left, right))
    {
        return None;
    }
    if incoming_projected.len() == current_projected.len() {
        return Some(incoming.len());
    }
    // Cursor-hydrated histories decode 1:1 with projected messages (each assistant
    // message already contains all calls for its round). Only slice a suffix when
    // incoming has that 1:1 mapping so canonical offsets stay exact.
    (incoming_projected.len() == incoming.len()).then_some(current_projected.len())
}

fn projected_messages_equivalent(incoming: &ProjectedMessage, current: &ProjectedMessage) -> bool {
    if incoming.role != current.role {
        return false;
    }
    let is_cursor_hydrated_id = incoming.message_id.starts_with("cursor-root:");
    match incoming.role {
        Role::System => {
            incoming.message_id == current.message_id && incoming.content == current.content
        }
        Role::User => {
            let identity_pinned = incoming.message_id.starts_with("runtime:")
                || incoming.message_id.starts_with("request-context:")
                || current.message_id.starts_with("runtime:")
                || current.message_id.starts_with("request-context:");
            if identity_pinned || !is_cursor_hydrated_id {
                incoming.message_id == current.message_id && incoming.content == current.content
            } else {
                incoming.content == current.content
            }
        }
        Role::Assistant => {
            if !is_cursor_hydrated_id && incoming.message_id != current.message_id {
                return false;
            }
            match (&incoming.content, &current.content) {
                (
                    ProjectedContent::Assistant {
                        text: left_text,
                        thinking: left_thinking,
                        replay_state: left_replay,
                        calls: left_calls,
                    },
                    ProjectedContent::Assistant {
                        text: right_text,
                        thinking: right_thinking,
                        replay_state: right_replay,
                        calls: right_calls,
                    },
                ) => {
                    left_text == right_text
                        && left_thinking == right_thinking
                        && left_replay == right_replay
                        && left_calls.len() == right_calls.len()
                        && left_calls
                            .iter()
                            .zip(right_calls.iter())
                            .all(|(left, right)| {
                                left.call_id == right.call_id
                                    && left.name == right.name
                                    && left.arguments == right.arguments
                            })
                }
                _ => false,
            }
        }
        Role::Tool => {
            if !is_cursor_hydrated_id && incoming.message_id != current.message_id {
                return false;
            }
            match (&incoming.content, &current.content) {
                (ProjectedContent::ToolResult(left), ProjectedContent::ToolResult(right)) => {
                    left.call_id == right.call_id
                        && left.name == right.name
                        && left.content == right.content
                        && left.is_error == right.is_error
                        && (left.image.is_none() || left.image == right.image)
                        && (left.provider_parts.is_empty()
                            || left.provider_parts == right.provider_parts)
                }
                _ => false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        model::{
            ModelLatency, ModelSpec, Origin, PreparedRun, PromptSpec, ReasoningSpec, Role,
            RunAction, RunKind, ToolCall, ToolResult, ToolRoundAssistant, ToolRoundId,
        },
        store::sqlite::CheckpointCache,
    };

    fn user_message(id: &str, text: &str) -> CanonicalMessage {
        CanonicalMessage::text(id, Role::User, Origin::User, text)
    }

    async fn temp_store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoints.db");
        let store = Store::connect(&format!("sqlite://{}", path.display()))
            .await
            .unwrap();
        (dir, store)
    }

    fn prepared_run(
        run_id: &str,
        conversation_id: &ConversationId,
        base: CheckpointId,
    ) -> PreparedRun {
        PreparedRun {
            run_id: RunId::new(run_id),
            cursor_request_id: Some("req".into()),
            conversation_id: conversation_id.clone(),
            kind: RunKind::Root,
            model: ModelSpec {
                model_id: "test-model".into(),
                display_name: None,
                reasoning: ReasoningSpec::default(),
                latency: ModelLatency::Standard,
                max_output_tokens: None,
                context_window_tokens: None,
                supports_image_generation: false,
                extra_params: serde_json::Value::Null,
            },
            prompt: PromptSpec {
                instructions: String::new(),
                tools: Vec::new(),
            },
            initial_messages: Vec::new(),
            action: RunAction::Start,
            base_checkpoint_id: base,
        }
    }

    #[test]
    fn checkpoint_cache_evicts_lru_and_shares_extended_prefix() {
        let cache = CheckpointCache::default();
        let base = shared_messages([user_message("m1", "first")]);
        cache.put(CheckpointId(1), base.clone());
        cache.put_extended(CheckpointId(2), &base, [user_message("m2", "second")]);

        let cached_parent = cache.get(CheckpointId(1)).unwrap();
        let cached_child = cache.get(CheckpointId(2)).unwrap();
        assert_eq!(cached_child.len(), 2);
        assert!(Arc::ptr_eq(&cached_parent[0], &cached_child[0]));

        // Touching id=1 keeps it hot while 3..=33 push out id=2 first.
        let _ = cache.get(CheckpointId(1));
        for id in 3..=33 {
            cache.put(CheckpointId(id), shared_messages([]));
        }
        assert!(cache.get(CheckpointId(1)).is_some());
        assert!(cache.get(CheckpointId(2)).is_none());
    }

    #[tokio::test]
    async fn checkpoint_writes_share_prefix_arcs_across_all_paths() {
        let (_dir, store) = temp_store().await;
        let conversation = ConversationId::new("shared-conv");
        let m1 = user_message("m1", "hello");
        let m2 = user_message("m2", "append");
        let m3 = user_message("m3", "once");

        let c1 = store
            .import_checkpoint(&conversation, std::slice::from_ref(&m1))
            .await
            .unwrap();
        let c1_cached = store.checkpoint_cache.get(c1).unwrap();

        // Re-importing an existing checkpoint must preserve its shared entry.
        let c1_again = store
            .import_checkpoint(&conversation, std::slice::from_ref(&m1))
            .await
            .unwrap();
        assert_eq!(c1_again, c1);
        assert!(Arc::ptr_eq(
            &c1_cached[0],
            &store.checkpoint_cache.get(c1).unwrap()[0]
        ));

        let claimed = store
            .claim_run(&prepared_run("run-1", &conversation, c1))
            .await
            .unwrap();
        assert_eq!(claimed.head_checkpoint_id, c1);

        let c2 = store
            .append_checkpoint(
                &conversation,
                &claimed.run_id,
                c1,
                std::slice::from_ref(&m2),
            )
            .await
            .unwrap();
        let c2_cached = store.checkpoint_cache.get(c2).unwrap();
        assert_eq!(c2_cached.len(), 2);
        assert!(Arc::ptr_eq(&c1_cached[0], &c2_cached[0]));

        let (c3, inserted) = store
            .append_message_once(&conversation, &claimed.run_id, c2, &m3)
            .await
            .unwrap();
        assert!(inserted);
        let c3_cached = store.checkpoint_cache.get(c3).unwrap();
        assert_eq!(c3_cached.len(), 3);
        assert!(Arc::ptr_eq(&c1_cached[0], &c3_cached[0]));
        assert!(Arc::ptr_eq(&c2_cached[1], &c3_cached[1]));

        // Tool round commit must populate the cache and share all prior messages.
        let round_id = ToolRoundId::new("round-1");
        store
            .create_tool_round(
                &round_id,
                &claimed.run_id,
                c3,
                &ToolRoundAssistant {
                    text: String::new(),
                    thinking: String::new(),
                    model_call_id: "call-1".into(),
                    replay_state: None,
                },
                &[ToolCall {
                    index: 0,
                    call_id: "call-1".into(),
                    model_call_id: "call-1".into(),
                    name: "Read".into(),
                    arguments_text: r#"{"path":"a.rs"}"#.into(),
                    arguments: serde_json::json!({"path": "a.rs"}),
                    argument_error: None,
                }],
                None,
            )
            .await
            .unwrap();
        let commit = store
            .commit_tool_result(
                &conversation,
                &claimed.run_id,
                &round_id,
                &ToolResult {
                    call_id: "call-1".into(),
                    content: "ok".into(),
                    is_error: false,
                    image: None,
                },
            )
            .await
            .unwrap();
        let c4_cached = store.checkpoint_cache.get(commit.checkpoint_id).unwrap();
        assert_eq!(c4_cached.len(), 5);
        assert!(Arc::ptr_eq(&c1_cached[0], &c4_cached[0]));
        assert!(Arc::ptr_eq(&c2_cached[1], &c4_cached[1]));
        assert!(Arc::ptr_eq(&c3_cached[2], &c4_cached[2]));

        // Importing a checkpoint extending current head shares the cached prefix.
        let mut extended = store
            .load_checkpoint_messages(commit.checkpoint_id)
            .await
            .unwrap();
        extended.push(user_message("m4", "imported-tail"));
        let c5 = store
            .import_checkpoint(&conversation, &extended)
            .await
            .unwrap();
        let c5_cached = store.checkpoint_cache.get(c5).unwrap();
        assert_eq!(c5_cached.len(), 6);
        for index in 0..5 {
            assert!(Arc::ptr_eq(&c4_cached[index], &c5_cached[index]));
        }

        // Prefix matching agrees with stored lineage.
        let (matched, count) = store
            .match_checkpoint_prefix(&conversation, c1, &[m2, m3])
            .await
            .unwrap();
        assert_eq!((matched, count), (c3, 2));
    }

    #[tokio::test]
    async fn import_checkpoint_reuses_current_when_cursor_hydrated_history_matches_projection() {
        let (_dir, store) = temp_store().await;
        let conversation = ConversationId::new("conv-hydrated-reuse");
        let root = store.ensure_conversation(&conversation).await.unwrap();
        let claimed = store
            .claim_run(&prepared_run("run-1", &conversation, root))
            .await
            .unwrap();

        let rc = CanonicalMessage::text(
            "request-context:event-1",
            Role::User,
            Origin::Prompt,
            "<user_info>macOS</user_info>",
        );
        let runtime = CanonicalMessage {
            message_id: "runtime:event-1".into(),
            role: Role::User,
            origin: Origin::Runtime,
            content: crate::model::MessageContent::Parts {
                parts: vec![crate::model::ContentPart::Text {
                    text: "inspect".into(),
                }],
            },
            runtime_event_id: Some("event-1".into()),
        };
        let cp1 = store
            .append_checkpoint(&conversation, &claimed.run_id, root, &[rc, runtime])
            .await
            .unwrap();

        let round_id = ToolRoundId::new("round-multi");
        store
            .create_tool_round(
                &round_id,
                &claimed.run_id,
                cp1,
                &ToolRoundAssistant {
                    text: String::new(),
                    thinking: "checking files".into(),
                    model_call_id: "model-1".into(),
                    replay_state: None,
                },
                &[
                    ToolCall {
                        index: 1,
                        call_id: "call-a".into(),
                        model_call_id: "model-1".into(),
                        name: "Read".into(),
                        arguments_text: r#"{"path":"a.rs"}"#.into(),
                        arguments: serde_json::json!({"path": "a.rs"}),
                        argument_error: None,
                    },
                    ToolCall {
                        index: 2,
                        call_id: "call-b".into(),
                        model_call_id: "model-1".into(),
                        name: "Read".into(),
                        arguments_text: r#"{"path":"b.rs"}"#.into(),
                        arguments: serde_json::json!({"path": "b.rs"}),
                        argument_error: None,
                    },
                ],
                None,
            )
            .await
            .unwrap();
        store
            .commit_tool_result(
                &conversation,
                &claimed.run_id,
                &round_id,
                &ToolResult {
                    call_id: "call-a".into(),
                    content: "contents-a".into(),
                    is_error: false,
                    image: None,
                },
            )
            .await
            .unwrap();
        let settled = store
            .commit_tool_result(
                &conversation,
                &claimed.run_id,
                &round_id,
                &ToolResult {
                    call_id: "call-b".into(),
                    content: "contents-b".into(),
                    is_error: false,
                    image: None,
                },
            )
            .await
            .unwrap();
        let final_cp = store
            .append_checkpoint(
                &conversation,
                &claimed.run_id,
                settled.checkpoint_id,
                &[CanonicalMessage {
                    message_id: "final-1".into(),
                    role: Role::Assistant,
                    origin: Origin::Assistant,
                    content: crate::model::MessageContent::Assistant {
                        text: "done".into(),
                        thinking: String::new(),
                        tool_round_id: None,
                        replay_state: None,
                        tool_calls: Vec::new(),
                    },
                    runtime_event_id: None,
                }],
            )
            .await
            .unwrap();

        let stored = store.load_checkpoint_messages(final_cp).await.unwrap();
        let wire = crate::cursor::checkpoint::messages::stable_messages(
            "system prompt",
            &stored,
            "test-model",
        )
        .unwrap();
        let hydrated: Vec<CanonicalMessage> = wire
            .iter()
            .enumerate()
            .skip(1)
            .map(|(ordinal, bytes)| {
                let id = format!(
                    "cursor-root:{}:{ordinal}",
                    crate::store::BlobId::digest(bytes).to_base64()
                );
                crate::cursor::checkpoint::messages::decode(bytes, id).unwrap()
            })
            .collect();

        let rows_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM checkpoint_messages")
            .fetch_one(store.pool())
            .await
            .unwrap();
        let imported = store
            .import_checkpoint(&conversation, &hydrated)
            .await
            .unwrap();
        let rows_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM checkpoint_messages")
            .fetch_one(store.pool())
            .await
            .unwrap();

        assert_eq!(
            imported, final_cp,
            "hydrated round-trip must reuse current checkpoint without re-importing under root"
        );
        assert_eq!(
            rows_after, rows_before,
            "reusing current checkpoint must not insert duplicate checkpoint_messages rows"
        );

        // Extending the hydrated history by 1 message should attach under current with only 1 new row.
        let mut extended = hydrated;
        extended.push(CanonicalMessage::text(
            "cursor-root:extra:99",
            Role::User,
            Origin::User,
            "official follow-up",
        ));
        let extended_cp = store
            .import_checkpoint(&conversation, &extended)
            .await
            .unwrap();
        let parent_id: i64 = sqlx::query_scalar(
            "SELECT parent_checkpoint_id FROM conversation_checkpoints WHERE checkpoint_id = ?",
        )
        .bind(extended_cp.0)
        .fetch_one(store.pool())
        .await
        .unwrap();
        let added_rows: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM checkpoint_messages WHERE checkpoint_id = ?")
                .bind(extended_cp.0)
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert_eq!(CheckpointId(parent_id), final_cp);
        assert_eq!(added_rows, 1);
    }
}
