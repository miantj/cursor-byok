//! Request-owned Cursor trace capture and terminal persistence.
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::store::{now_ms, CursorTraceArtifactWrite, CursorTraceData, CursorTraceFinish, Store};

// Bound both bytes and allocation/row overhead even for long-lived streams with tiny chunks.
const MAX_CAPTURE_BYTES: usize = 16 * 1024 * 1024;
const MAX_CAPTURE_ARTIFACTS: usize = 4096;

#[derive(Clone)]
pub struct CursorTraceRecorder {
    inner: Arc<Inner>,
}

struct Inner {
    request_id: String,
    response_source: &'static str,
    recording: Mutex<Option<Recording>>,
}

struct Recording {
    data: CursorTraceData,
    remaining_bytes: usize,
    terminal: oneshot::Sender<CursorTraceFinish>,
}

impl CursorTraceRecorder {
    pub async fn start(
        store: Store,
        request_id: String,
        conversation_id: Option<&str>,
        route: &str,
        model_id: Option<&str>,
    ) -> Self {
        let received_at_ms = now_ms();
        let (ready_tx, ready_rx) = oneshot::channel();
        let (terminal, terminal_rx) = oneshot::channel();
        let response_source = if route == "cursor_official" {
            "cursor_official"
        } else {
            "byok_server"
        };
        let id = request_id.clone();
        let conversation_id = conversation_id.map(str::to_owned);
        let route = route.to_owned();
        let model_id = model_id.map(str::to_owned);

        // The worker owns both writes. If the caller is cancelled while starting,
        // dropping the terminal sender still lets it close any inserted row.
        tokio::spawn(async move {
            let detailed = match store
                .start_cursor_trace(
                    &id,
                    conversation_id.as_deref(),
                    &route,
                    model_id.as_deref(),
                    received_at_ms,
                )
                .await
            {
                Ok(detailed) => detailed,
                Err(error) => {
                    tracing::warn!(request_id = %id, %error, "failed to start Cursor trace");
                    return;
                }
            };
            let _ = ready_tx.send(detailed);
            let mut finish = terminal_rx.await.unwrap_or_else(|_| CursorTraceFinish {
                status: "cancelled",
                error: None,
                finished_at_ms: now_ms(),
                data: CursorTraceData::default(),
            });
            if let Err(error) = store
                .finish_cursor_trace(&id, received_at_ms, &finish)
                .await
            {
                tracing::warn!(request_id = %id, %error, "failed to finish Cursor trace");
                // Details are optional. A rejected artifact must not strand the summary
                // in 'running'; the first transaction has rolled back in its entirety.
                if !finish.data.artifacts.is_empty() {
                    finish.data.artifacts.clear();
                    if let Err(error) = store
                        .finish_cursor_trace(&id, received_at_ms, &finish)
                        .await
                    {
                        tracing::warn!(request_id = %id, %error, "failed to finish Cursor trace summary");
                    }
                }
            }
        });
        let recording = ready_rx.await.ok().map(|detailed| Recording {
            data: CursorTraceData::default(),
            remaining_bytes: if detailed { MAX_CAPTURE_BYTES } else { 0 },
            terminal,
        });
        Self {
            inner: Arc::new(Inner {
                request_id,
                response_source,
                recording: Mutex::new(recording),
            }),
        }
    }

    pub fn request_id(&self) -> &str {
        &self.inner.request_id
    }

    pub fn same_trace(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub fn request(&self, data: Bytes) {
        if let Some(recording) = self.inner.recording.lock().as_mut() {
            recording.data.request_bytes = recording
                .data
                .request_bytes
                .saturating_add(byte_count(&data));
            recording.capture("run_inference_request", "cursor_client", data);
        }
    }

    pub fn response_started(&self, status: u16) {
        if let Some(recording) = self.inner.recording.lock().as_mut() {
            recording.data.http_status.get_or_insert(status);
            recording
                .data
                .first_response_at_ms
                .get_or_insert_with(now_ms);
        }
    }

    pub fn response(&self, data: Bytes) {
        if let Some(recording) = self.inner.recording.lock().as_mut() {
            recording.data.response_bytes = recording
                .data
                .response_bytes
                .saturating_add(byte_count(&data));
            recording.data.response_event_count =
                recording.data.response_event_count.saturating_add(1);
            recording
                .data
                .first_response_at_ms
                .get_or_insert_with(now_ms);
            recording.capture("run_inference_response", self.inner.response_source, data);
        }
    }

    pub fn finish(&self, status: &'static str, error: Option<String>) {
        self.inner.finish(status, error);
    }
}

impl Inner {
    fn finish(&self, status: &'static str, error: Option<String>) {
        if let Some(recording) = self.recording.lock().take() {
            let _ = recording.terminal.send(CursorTraceFinish {
                status,
                error,
                finished_at_ms: now_ms(),
                data: recording.data,
            });
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.finish("cancelled", None);
    }
}

impl Recording {
    fn capture(&mut self, artifact_type: &'static str, source: &'static str, data: Bytes) {
        let captured = self.remaining_bytes.min(data.len());
        if captured == 0 || self.data.artifacts.len() >= MAX_CAPTURE_ARTIFACTS {
            return;
        }
        self.remaining_bytes -= captured;
        self.data.artifacts.push(CursorTraceArtifactWrite {
            artifact_type,
            source,
            // Copy only the captured bytes; a small Bytes slice could retain a huge backing allocation.
            data: data[..captured].to_vec(),
            byte_count: data.len(),
            created_at_ms: now_ms(),
        });
    }
}

fn byte_count(data: &Bytes) -> i64 {
    i64::try_from(data.len()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests;
