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

struct DeferredStart {
    store: Store,
    conversation_id: Option<String>,
    route: String,
    model_id: Option<String>,
}

enum RecordingBackend {
    Active(oneshot::Sender<CursorTraceFinish>),
    Deferred(Box<DeferredStart>),
}

struct Recording {
    data: CursorTraceData,
    remaining_bytes: usize,
    backend: RecordingBackend,
}

impl CursorTraceRecorder {
    pub fn start(
        store: Store,
        request_id: String,
        conversation_id: Option<&str>,
        route: &str,
        model_id: Option<&str>,
    ) -> Self {
        let detailed = store.detailed_logging_cached();
        let response_source = response_source_for_route(route);
        let (terminal, terminal_rx) = oneshot::channel();
        spawn_trace_worker(
            store,
            request_id.clone(),
            conversation_id.map(str::to_owned),
            route.to_owned(),
            model_id.map(str::to_owned),
            now_ms(),
            terminal_rx,
        );
        Self {
            inner: Arc::new(Inner {
                request_id,
                response_source,
                recording: Mutex::new(Some(Recording {
                    data: CursorTraceData::default(),
                    remaining_bytes: if detailed { MAX_CAPTURE_BYTES } else { 0 },
                    backend: RecordingBackend::Active(terminal),
                })),
            }),
        }
    }

    /// Creates a trace recorder that accumulates summary counts (and bounded
    /// detail artifacts when detailed logging is enabled) in memory without
    /// writing to SQLite until `activate()` is called. If finished or dropped
    /// without activation, zero database writes occur.
    pub fn start_deferred(
        store: Store,
        request_id: String,
        conversation_id: Option<&str>,
        route: &str,
        model_id: Option<&str>,
    ) -> Self {
        let detailed = store.detailed_logging_cached();
        let response_source = response_source_for_route(route);
        Self {
            inner: Arc::new(Inner {
                request_id,
                response_source,
                recording: Mutex::new(Some(Recording {
                    data: CursorTraceData::default(),
                    remaining_bytes: if detailed { MAX_CAPTURE_BYTES } else { 0 },
                    backend: RecordingBackend::Deferred(Box::new(DeferredStart {
                        store,
                        conversation_id: conversation_id.map(str::to_owned),
                        route: route.to_owned(),
                        model_id: model_id.map(str::to_owned),
                    })),
                })),
            }),
        }
    }

    /// Transitions a deferred trace into an active SQLite-backed trace.
    /// Returns `true` only on the first activation.
    pub fn activate(&self) -> bool {
        let mut guard = self.inner.recording.lock();
        let Some(recording) = guard.as_mut() else {
            return false;
        };
        if !matches!(recording.backend, RecordingBackend::Deferred(_)) {
            return false;
        }
        let received_at_ms = now_ms();
        // Prewarm frames (such as RunReady) arrived before adoption; clear
        // first_response_at_ms so the first post-adoption response records real TTFR.
        recording.data.first_response_at_ms = None;
        let (terminal, rx) = oneshot::channel();
        let RecordingBackend::Deferred(deferred) =
            std::mem::replace(&mut recording.backend, RecordingBackend::Active(terminal))
        else {
            unreachable!();
        };
        spawn_trace_worker(
            deferred.store,
            self.inner.request_id.clone(),
            deferred.conversation_id,
            deferred.route,
            deferred.model_id,
            received_at_ms,
            rx,
        );
        true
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

    pub fn set_http_status(&self, status: u16) {
        if let Some(recording) = self.inner.recording.lock().as_mut() {
            recording.data.http_status.get_or_insert(status);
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

    pub fn response_control(&self, data: Bytes) {
        self.record_response(data, false);
    }

    pub fn response(&self, data: Bytes) {
        self.record_response(data, true);
    }

    fn record_response(&self, data: Bytes, counts_as_first_response: bool) {
        if let Some(recording) = self.inner.recording.lock().as_mut() {
            recording.data.response_bytes = recording
                .data
                .response_bytes
                .saturating_add(byte_count(&data));
            recording.data.response_event_count =
                recording.data.response_event_count.saturating_add(1);
            if counts_as_first_response {
                recording
                    .data
                    .first_response_at_ms
                    .get_or_insert_with(now_ms);
            }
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
            if let RecordingBackend::Active(terminal) = recording.backend {
                let _ = terminal.send(CursorTraceFinish {
                    status,
                    error,
                    finished_at_ms: now_ms(),
                    data: recording.data,
                });
            }
        }
    }
}

fn response_source_for_route(route: &str) -> &'static str {
    if route == "cursor_official" {
        "cursor_official"
    } else {
        "byok_server"
    }
}

fn spawn_trace_worker(
    store: Store,
    id: String,
    conversation_id: Option<String>,
    route: String,
    model_id: Option<String>,
    received_at_ms: i64,
    terminal_rx: oneshot::Receiver<CursorTraceFinish>,
) {
    // The worker owns both writes off the request hot path. If the caller
    // drops or finishes before the initial INSERT commits, the oneshot still
    // delivers the terminal payload right after start_cursor_trace succeeds.
    tokio::spawn(async move {
        if let Err(error) = store
            .start_cursor_trace(
                &id,
                conversation_id.as_deref(),
                &route,
                model_id.as_deref(),
                received_at_ms,
            )
            .await
        {
            tracing::warn!(request_id = %id, %error, "failed to start Cursor trace");
            return;
        }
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
