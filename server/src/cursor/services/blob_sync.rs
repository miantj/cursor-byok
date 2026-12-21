//! Synchronizes content-addressed blobs with Cursor.
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU32, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use futures_util::stream::{self, StreamExt, TryStreamExt};
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::{
    cursor::protocol::proto::agent::v1 as pb,
    cursor::services::observability::CursorTraceRecorder,
    cursor::transport::TransportHandle,
    store::{BlobEdge, BlobId, Store},
    Error, Result,
};

type BlobSetSender = oneshot::Sender<Result<()>>;

const SET_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const GET_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const MAX_CONCURRENT_REMOTE_GETS: usize = 32;
const MAX_CONCURRENT_REMOTE_SETS: usize = 32;
const SLOW_SET_ACK_WARN_MS: u128 = 1_000;

#[derive(Clone)]
pub struct BlobSynchronizer {
    inner: Arc<Inner>,
}

struct Inner {
    request_id: String,
    store: Store,
    handle: TransportHandle,
    next_id: AtomicU32,
    set_requests: Mutex<HashMap<u32, PendingSet>>,
    acked_blobs: Mutex<HashSet<BlobId>>,
    get_requests: Mutex<HashMap<u32, PendingGet>>,
    remote_gets: AtomicUsize,
}

struct PendingSet {
    blob_id: BlobId,
    sent_at: std::time::Instant,
    result: BlobSetSender,
}

struct PendingGet {
    blob_id: BlobId,
    result: oneshot::Sender<Result<Option<Vec<u8>>>>,
}

struct PendingRequestGuard<'a, T> {
    map: &'a Mutex<HashMap<u32, T>>,
    id: Option<u32>,
}

impl<'a, T> PendingRequestGuard<'a, T> {
    fn new(map: &'a Mutex<HashMap<u32, T>>, id: u32) -> Self {
        Self { map, id: Some(id) }
    }

    fn disarm(&mut self) {
        self.id = None;
    }
}

impl<T> Drop for PendingRequestGuard<'_, T> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            self.map.lock().remove(&id);
        }
    }
}

impl BlobSynchronizer {
    pub fn new(request_id: String, store: Store, handle: TransportHandle) -> Self {
        Self {
            inner: Arc::new(Inner {
                request_id,
                store,
                handle,
                next_id: AtomicU32::new(1),
                set_requests: Mutex::new(HashMap::new()),
                acked_blobs: Mutex::new(HashSet::new()),
                get_requests: Mutex::new(HashMap::new()),
                remote_gets: AtomicUsize::new(0),
            }),
        }
    }

    pub fn remote_get_count(&self) -> usize {
        self.inner.remote_gets.load(Ordering::Relaxed)
    }

    pub fn request_id(&self) -> &str {
        &self.inner.request_id
    }

    pub(crate) fn trace(&self) -> Option<&CursorTraceRecorder> {
        self.inner.handle.trace()
    }

    pub async fn persist(&self, data: &[u8], edges: &[BlobEdge]) -> Result<BlobId> {
        let id = self.inner.store.put_blob(data, edges).await?;
        let result = self.ensure_set(&id, data).await;
        if let Some(trace) = self.inner.handle.trace() {
            trace.linked_blob(
                "blob_set",
                "byok_server",
                &id,
                serde_json::json!({
                    "byte_count": data.len(),
                    "status": if result.is_ok() { "acknowledged" } else { "error" },
                    "error": result.as_ref().err().map(ToString::to_string),
                    "edges": edges.iter().map(|edge| serde_json::json!({
                        "child_blob_id": edge.child.to_base64(),
                        "field_name": edge.field_name,
                    })).collect::<Vec<_>>(),
                }),
            );
        }
        result?;
        Ok(id)
    }

    pub async fn persist_many(&self, blobs: &[&[u8]]) -> Result<Vec<BlobId>> {
        if blobs.is_empty() {
            return Ok(Vec::new());
        }
        if blobs.len() == 1 {
            return Ok(vec![self.persist(blobs[0], &[]).await?]);
        }
        let ids: Vec<BlobId> = blobs.iter().map(|data| BlobId::digest(data)).collect();
        let batch: Vec<(BlobId, &[u8])> = ids.iter().cloned().zip(blobs.iter().copied()).collect();
        self.inner.store.put_blobs_batch(&batch).await?;

        let mut unique = Vec::with_capacity(blobs.len());
        let mut seen = HashSet::with_capacity(blobs.len());
        for (id, data) in ids.iter().zip(blobs.iter()) {
            if seen.insert(id.clone()) {
                unique.push((id.clone(), data.to_vec()));
            }
        }

        let results: Vec<(BlobId, usize, Result<()>)> = stream::iter(unique)
            .map(|(id, data)| {
                let sync = self.clone();
                async move {
                    let byte_count = data.len();
                    let result = sync.ensure_set(&id, &data).await;
                    (id, byte_count, result)
                }
            })
            .buffer_unordered(MAX_CONCURRENT_REMOTE_SETS)
            .collect()
            .await;

        let mut first_error = None;
        for (id, byte_count, result) in results {
            if let Some(trace) = self.inner.handle.trace() {
                trace.linked_blob(
                    "blob_set",
                    "byok_server",
                    &id,
                    serde_json::json!({
                        "byte_count": byte_count,
                        "status": if result.is_ok() { "acknowledged" } else { "error" },
                        "error": result.as_ref().err().map(ToString::to_string),
                        "edges": [],
                    }),
                );
            }
            if let Err(error) = result {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(ids)
    }

    async fn ensure_set(&self, blob_id: &BlobId, data: &[u8]) -> Result<()> {
        if self.inner.acked_blobs.lock().contains(blob_id) {
            return Ok(());
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        self.inner.set_requests.lock().insert(
            id,
            PendingSet {
                blob_id: blob_id.clone(),
                sent_at: std::time::Instant::now(),
                result: sender,
            },
        );
        let mut guard = PendingRequestGuard::new(&self.inner.set_requests, id);
        self.inner.handle.emit(&pb::AgentServerMessage {
            ttft_breakdown: None,
            message: Some(pb::agent_server_message::Message::KvServerMessage(
                pb::KvServerMessage {
                    id,
                    span_context: None,
                    message: Some(pb::kv_server_message::Message::SetBlobArgs(
                        pb::SetBlobArgs {
                            blob_id: blob_id.as_bytes().to_vec(),
                            blob_data: data.to_vec(),
                        },
                    )),
                },
            )),
        })?;
        let cancellation = self.inner.handle.disconnect_token();
        tokio::select! {
            result = receiver => {
                guard.disarm();
                result.map_err(|_| Error::Protocol("KV SET response channel closed".into()))?
            }
            _ = cancellation.cancelled() => Err(Error::Cancelled),
            _ = tokio::time::sleep(SET_TIMEOUT) => Err(Error::Protocol(format!("KV SET timed out: {}", blob_id.to_base64()))),
        }
    }

    pub async fn get(&self, blob_id: &BlobId) -> Result<Option<Vec<u8>>> {
        if let Some(data) = self.inner.store.get_blob(blob_id).await? {
            self.trace_local_get(blob_id, data.len());
            return Ok(Some(data));
        }
        let data = self.fetch_remote_raw(blob_id).await?;
        if let Some(bytes) = data.as_deref() {
            self.inner.store.put_blob(bytes, &[]).await?;
        }
        self.trace_remote_ok(blob_id, data.as_deref());
        Ok(data)
    }

    pub async fn get_many(&self, blob_ids: &[BlobId]) -> Result<Vec<Option<Vec<u8>>>> {
        if blob_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut cached = self.inner.store.get_blobs_batch(blob_ids).await?;
        if self.inner.handle.trace().is_some() {
            for blob_id in blob_ids {
                if let Some(bytes) = cached.get(blob_id) {
                    self.trace_local_get(blob_id, bytes.len());
                }
            }
        }

        let mut missing = Vec::new();
        let mut has_duplicates = false;
        let mut seen = HashSet::with_capacity(blob_ids.len());
        for blob_id in blob_ids {
            if !seen.insert(blob_id) {
                has_duplicates = true;
            } else if !cached.contains_key(blob_id) {
                missing.push(blob_id.clone());
            }
        }

        if !missing.is_empty() {
            let fetched: Vec<(BlobId, Option<Vec<u8>>)> = stream::iter(missing)
                .map(|id| {
                    let sync = self.clone();
                    async move {
                        let data = sync.fetch_remote_raw(&id).await?;
                        Ok::<_, Error>((id, data))
                    }
                })
                .buffer_unordered(MAX_CONCURRENT_REMOTE_GETS)
                .try_collect()
                .await?;
            let to_persist: Vec<(BlobId, &[u8])> = fetched
                .iter()
                .filter_map(|(id, data)| data.as_deref().map(|bytes| (id.clone(), bytes)))
                .collect();
            if !to_persist.is_empty() {
                self.inner.store.put_blobs_batch(&to_persist).await?;
            }
            for (id, data) in fetched {
                self.trace_remote_ok(&id, data.as_deref());
                if let Some(data) = data {
                    cached.insert(id, data);
                }
            }
        }

        let mut results = Vec::with_capacity(blob_ids.len());
        for blob_id in blob_ids {
            let data = if has_duplicates {
                cached.get(blob_id).cloned()
            } else {
                cached.remove(blob_id)
            };
            results.push(data);
        }
        Ok(results)
    }

    pub(crate) fn trace_local_get(&self, blob_id: &BlobId, byte_count: usize) {
        if let Some(trace) = self.inner.handle.trace() {
            trace.linked_blob(
                "blob_get",
                "byok_server",
                blob_id,
                serde_json::json!({
                    "byte_count": byte_count,
                    "source": "local_store",
                    "status": "found",
                }),
            );
        }
    }

    async fn fetch_remote_raw(&self, blob_id: &BlobId) -> Result<Option<Vec<u8>>> {
        self.inner.remote_gets.fetch_add(1, Ordering::Relaxed);
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        self.inner.get_requests.lock().insert(
            id,
            PendingGet {
                blob_id: blob_id.clone(),
                result: sender,
            },
        );
        let mut guard = PendingRequestGuard::new(&self.inner.get_requests, id);
        if let Err(error) = self.inner.handle.emit(&pb::AgentServerMessage {
            ttft_breakdown: None,
            message: Some(pb::agent_server_message::Message::KvServerMessage(
                pb::KvServerMessage {
                    id,
                    span_context: None,
                    message: Some(pb::kv_server_message::Message::GetBlobArgs(
                        pb::GetBlobArgs {
                            blob_id: blob_id.as_bytes().to_vec(),
                        },
                    )),
                },
            )),
        }) {
            self.trace_remote_error(blob_id, &error);
            return Err(error);
        }
        let cancellation = self.inner.handle.disconnect_token();
        let result = tokio::select! {
            result = receiver => {
                guard.disarm();
                result.map_err(|_| Error::Protocol("KV GET response channel closed".into()))?
            }
            _ = cancellation.cancelled() => Err(Error::Cancelled),
            _ = tokio::time::sleep(GET_TIMEOUT) => Err(Error::Protocol(format!("KV GET timed out: {}", blob_id.to_base64()))),
        };
        if let Err(error) = &result {
            self.trace_remote_error(blob_id, error);
        }
        result
    }

    fn trace_remote_ok(&self, blob_id: &BlobId, data: Option<&[u8]>) {
        if let Some(trace) = self.inner.handle.trace() {
            match data {
                Some(data) => {
                    trace.linked_blob(
                        "blob_get",
                        "cursor_client",
                        blob_id,
                        serde_json::json!({
                            "byte_count": data.len(),
                            "source": "cursor_client",
                            "status": "found",
                        }),
                    );
                }
                None => {
                    trace.artifact(
                        "blob_get",
                        "cursor_client",
                        &[],
                        serde_json::json!({
                            "blob_id": blob_id.to_base64(),
                            "status": "missing",
                        }),
                    );
                }
            }
        }
    }

    fn trace_remote_error(&self, blob_id: &BlobId, error: &Error) {
        if let Some(trace) = self.inner.handle.trace() {
            trace.artifact(
                "blob_get",
                "cursor_client",
                &[],
                serde_json::json!({
                    "blob_id": blob_id.to_base64(),
                    "status": "error",
                    "error": error.to_string(),
                }),
            );
        }
    }

    pub async fn cache_received(&self, blob_id: &BlobId, data: &[u8]) -> Result<()> {
        let actual = BlobId::digest(data);
        if actual != *blob_id {
            return Err(Error::Protocol(format!(
                "received Blob hash mismatch: expected {}, got {}",
                blob_id.to_base64(),
                actual.to_base64()
            )));
        }
        self.inner.store.put_blob(data, &[]).await?;
        Ok(())
    }

    pub async fn handle_client(&self, message: pb::KvClientMessage) -> Result<()> {
        match message.message {
            Some(pb::kv_client_message::Message::SetBlobResult(result)) => {
                if let Some(pending) = self.inner.set_requests.lock().remove(&message.id) {
                    if let Some(error) = result.error {
                        let rejected = rejected_set(&pending.blob_id, &error.message);
                        if !matches!(rejected, Error::Cancelled) {
                            tracing::error!(
                                request_id = self.request_id(),
                                kv_id = message.id,
                                blob_id = pending.blob_id.to_base64(),
                                error = error.message,
                                "Cursor rejected Blob SET"
                            );
                        }
                        let _ = pending.result.send(Err(rejected));
                    } else {
                        let elapsed_ms = pending.sent_at.elapsed().as_millis();
                        if elapsed_ms >= SLOW_SET_ACK_WARN_MS {
                            tracing::warn!(
                                request_id = self.request_id(),
                                kv_id = message.id,
                                blob_id = pending.blob_id.to_base64(),
                                elapsed_ms,
                                "slow Cursor Blob SET acknowledgement"
                            );
                        } else {
                            tracing::debug!(
                                request_id = self.request_id(),
                                kv_id = message.id,
                                blob_id = pending.blob_id.to_base64(),
                                elapsed_ms,
                                "Cursor acknowledged Blob SET"
                            );
                        }
                        self.inner.acked_blobs.lock().insert(pending.blob_id);
                        let _ = pending.result.send(Ok(()));
                    }
                } else {
                    tracing::warn!(
                        request_id = self.request_id(),
                        kv_id = message.id,
                        "unknown Cursor Blob SET acknowledgement"
                    );
                }
            }
            Some(pb::kv_client_message::Message::GetBlobResult(result)) => {
                if let Some(pending) = self.inner.get_requests.lock().remove(&message.id) {
                    let value = if let Some(error) = result.error {
                        Err(Error::Protocol(format!("KV GET: {}", error.message)))
                    } else if let Some(data) = result.blob_data {
                        let actual = BlobId::digest(&data);
                        if actual != pending.blob_id {
                            Err(Error::Protocol(format!(
                                "KV GET Blob hash mismatch: expected {}, got {}",
                                pending.blob_id.to_base64(),
                                actual.to_base64()
                            )))
                        } else {
                            Ok(Some(data))
                        }
                    } else {
                        Ok(None)
                    };
                    let _ = pending.result.send(value);
                } else {
                    tracing::warn!(
                        request_id = self.request_id(),
                        kv_id = message.id,
                        "unknown Cursor Blob GET response"
                    );
                }
            }
            None => {}
        }
        Ok(())
    }
}

fn rejected_set(blob_id: &BlobId, message: &str) -> Error {
    if message.eq_ignore_ascii_case("canceled") {
        Error::Cancelled
    } else {
        Error::Protocol(format!("KV SET {}: {message}", blob_id.to_base64()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_cancel_is_not_a_protocol_failure() {
        let blob_id = BlobId::digest(b"blob");
        assert!(matches!(
            rejected_set(&blob_id, "Canceled"),
            Error::Cancelled
        ));
        assert!(matches!(
            rejected_set(&blob_id, "canceled"),
            Error::Cancelled
        ));
        let rejected = rejected_set(&blob_id, "hash mismatch");
        match &rejected {
            Error::Protocol(message) => assert!(message.contains("hash mismatch"), "{message}"),
            other => panic!("expected a protocol error, got {other}"),
        }
    }

    #[test]
    fn set_timeout_allows_slow_cursor_acknowledgements() {
        assert_eq!(SET_TIMEOUT, Duration::from_secs(30 * 60));
    }

    #[test]
    fn get_timeout_allows_slow_cursor_responses() {
        assert_eq!(GET_TIMEOUT, Duration::from_secs(10 * 60));
    }

    #[test]
    fn pending_request_guard_removes_entry_unless_disarmed() {
        let map = Mutex::new(HashMap::new());
        map.lock().insert(1, "dropped");
        map.lock().insert(2, "disarmed");
        {
            let _dropped = PendingRequestGuard::new(&map, 1);
            let mut disarmed = PendingRequestGuard::new(&map, 2);
            disarmed.disarm();
        }
        assert!(!map.lock().contains_key(&1));
        assert!(map.lock().contains_key(&2));
    }

    #[tokio::test]
    async fn persist_many_stores_all_blobs_and_preserves_order() {
        use prost::Message;

        let dir = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            dir.path().join("blobs.db").display()
        ))
        .await
        .unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let trace = crate::cursor::services::observability::CursorTraceService::new(store.clone())
            .recorder("persist-many-test");
        let handle = TransportHandle::new(
            "persist-many-test".into(),
            tx,
            Arc::new(crate::cursor::transport::OutputHub::default()),
            trace,
        );
        let mut frames = handle.subscribe();
        let sync = BlobSynchronizer::new("persist-many-test".into(), store.clone(), handle);

        let sync_ack = sync.clone();
        let ack_task = tokio::spawn(async move {
            let mut kv_ids = Vec::new();
            while kv_ids.len() < 3 {
                let frame = frames.recv().await.unwrap();
                let (_, payload) = crate::cursor::protocol::connect::decode_frames(&frame)
                    .unwrap()
                    .pop()
                    .unwrap();
                let server = pb::AgentServerMessage::decode(payload).unwrap();
                if let Some(pb::agent_server_message::Message::KvServerMessage(kv)) = server.message
                {
                    kv_ids.push(kv.id);
                }
            }
            // Acknowledge in reverse order to exercise concurrent SET handling.
            for id in kv_ids.into_iter().rev() {
                sync_ack
                    .handle_client(pb::KvClientMessage {
                        id,
                        message: Some(pb::kv_client_message::Message::SetBlobResult(
                            pb::SetBlobResult { error: None },
                        )),
                    })
                    .await
                    .unwrap();
            }
        });

        let ids = sync
            .persist_many(&[b"alpha", b"beta", b"alpha", b"gamma"])
            .await
            .unwrap();
        ack_task.await.unwrap();

        assert_eq!(
            ids,
            vec![
                BlobId::digest(b"alpha"),
                BlobId::digest(b"beta"),
                BlobId::digest(b"alpha"),
                BlobId::digest(b"gamma"),
            ]
        );
        assert_eq!(store.get_blob(&ids[0]).await.unwrap().unwrap(), b"alpha");
        assert_eq!(store.get_blob(&ids[1]).await.unwrap().unwrap(), b"beta");
        assert_eq!(store.get_blob(&ids[3]).await.unwrap().unwrap(), b"gamma");
    }
}
