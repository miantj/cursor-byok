//! Handles `POST /aiserver.v1.InferenceService/RunInference` directly inside the MITM proxy
//! so full-duplex HTTP/2 streaming never hits hudsucker's HTTP/1.1 request downgrade.
use std::{
    collections::HashMap,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    task::Poll,
    time::Duration,
};

use bytes::Bytes;
use futures_util::{stream, Stream, StreamExt};
use hudsucker::{
    hyper::{
        body::Body as HttpBody,
        header::{self, HeaderValue},
        HeaderMap, Request, Response, StatusCode,
    },
    Body as ProxyBody, Error as ProxyError,
};
use prost::Message;
use tokio::sync::{mpsc, watch, Notify};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use crate::{
    api::cursor::proxy::remove_hop_by_hop_headers,
    cursor::{
        protocol::connect::{encode_error_end_stream, ConnectCode, ConnectStreamError},
        services::observability::CursorTraceRecorder,
    },
    local_app::{body_data_stream, proxy_host_allowed},
    model::ModelConfig,
    network::NetworkClients,
    provider::{ModelEvent, Provider},
    store::Store,
};

use super::{
    codec::{
        decode_client_message, encode_connect_frame, encode_end_stream, encode_raw_connect_frame,
        run_inference_client_message::Message as ClientMsg,
        run_inference_server_message::Message as ServerMsg, ConnectFrameDecoder,
        InferenceRequestedModel, RunInferenceClientMessage, RunInferenceHeartbeat,
        RunInferenceInvocationEnd, RunInferenceInvocationError, RunInferenceInvocationResponse,
        RunInferenceInvokeModel, RunInferencePromptModelMetadata, RunInferenceRunReady,
        RunInferenceRunRequest, RunInferenceServerMessage, RUN_INFERENCE_PATH,
    },
    translate::{resolved_context_window_tokens, to_model_invocation, ResponseTranslator},
};

const CURSOR_UPSTREAM: &str = "https://api2.cursor.sh";
const STREAM_CHANNEL_CAPACITY: usize = 64;
const SSE_ROUTE_WAIT: Duration = Duration::from_secs(2);
const UPSTREAM_SSE_TTL: Duration = Duration::from_secs(30);
const MAX_INVOCATION_RETRIES: u32 = 3;
const INITIAL_RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

pub enum BidiAppendRoute {
    Handled,
    ForwardUpstream,
    NotRunInference,
}

pub enum SseRoute {
    Byok(axum::response::Response<axum::body::Body>),
    Official(OfficialSseTrace),
    Conflict,
}

pub struct OfficialSseTrace {
    trace: CursorTraceRecorder,
    cleanup: Option<OfficialSseCleanup>,
}

impl OfficialSseTrace {
    pub fn fail(mut self, message: &str) {
        self.trace.finish("error", Some(message.to_owned()));
        self.cleanup = None;
    }

    pub fn wrap_response(
        mut self,
        response: axum::response::Response<axum::body::Body>,
    ) -> axum::response::Response<axum::body::Body> {
        let status = response.status();
        self.trace.response_started(status.as_u16());
        let (parts, body) = response.into_parts();
        let stream = TracedUpstreamStream {
            inner: Box::pin(body.into_data_stream()),
            status,
            trace: Some(self.trace.clone()),
            _cleanup: self.cleanup.take(),
        };
        axum::response::Response::from_parts(parts, axum::body::Body::from_stream(stream))
    }
}

impl Drop for OfficialSseTrace {
    fn drop(&mut self) {
        if self.cleanup.is_some() {
            self.trace.finish("cancelled", None);
        }
    }
}

type SseSessions = Arc<Mutex<HashMap<String, SseSession>>>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum OfficialPhase {
    Waiting,
    Active,
    Closed,
}

struct OfficialSseCleanup {
    runtime: tokio::runtime::Handle,
    sessions: SseSessions,
    key: String,
    trace: CursorTraceRecorder,
}

impl Drop for OfficialSseCleanup {
    fn drop(&mut self) {
        let mut sessions = self
            .sessions
            .lock()
            .expect("RunInference SSE sessions lock poisoned");
        if let Some(SseSession::Upstream { phase, trace, .. }) = sessions.get_mut(&self.key) {
            if trace.same_trace(&self.trace) {
                // Cursor can send the matching BidiAppend after the SSE body closes.
                *phase = OfficialPhase::Closed;
                schedule_expiry(
                    &self.runtime,
                    &self.sessions,
                    &self.key,
                    trace,
                    OfficialPhase::Closed,
                );
            }
        }
    }
}

enum SseSession {
    Pending {
        ready: Arc<Notify>,
    },
    Byok {
        in_tx: mpsc::Sender<Result<Bytes, ProxyError>>,
        out_rx: Option<mpsc::Receiver<Result<Bytes, ProxyError>>>,
    },
    Upstream {
        phase: OfficialPhase,
        trace: CursorTraceRecorder,
    },
}

struct PendingGuard {
    sessions: SseSessions,
    key: String,
    ready: Arc<Notify>,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        let mut sessions = self
            .sessions
            .lock()
            .expect("RunInference SSE sessions lock poisoned");
        if matches!(
            sessions.get(&self.key),
            Some(SseSession::Pending { ready }) if Arc::ptr_eq(ready, &self.ready)
        ) {
            sessions.remove(&self.key);
            self.ready.notify_waiters();
        }
    }
}

#[derive(Clone)]
pub struct RunInferenceService {
    store: Store,
    provider: Arc<dyn Provider>,
    clients: NetworkClients,
    sse_sessions: SseSessions,
    sse_notify: Arc<Notify>,
    retry_base_delay: Duration,
}

impl RunInferenceService {
    pub fn new(store: Store, provider: Arc<dyn Provider>, clients: NetworkClients) -> Self {
        Self {
            store,
            provider,
            clients,
            sse_sessions: Arc::new(Mutex::new(HashMap::new())),
            sse_notify: Arc::new(Notify::new()),
            retry_base_delay: INITIAL_RETRY_DELAY,
        }
    }

    #[cfg(test)]
    fn with_retry_base_delay(mut self, retry_base_delay: Duration) -> Self {
        self.retry_base_delay = retry_base_delay;
        self
    }

    pub async fn try_route_existing_bidi_append(
        &self,
        request_id: &str,
        payload: &[u8],
    ) -> Option<BidiAppendRoute> {
        enum Existing {
            Byok(mpsc::Sender<Result<Bytes, ProxyError>>),
            Upstream(CursorTraceRecorder),
        }
        let existing = loop {
            let state = {
                let sessions = self
                    .sse_sessions
                    .lock()
                    .expect("RunInference SSE sessions lock poisoned");
                match sessions.get(request_id) {
                    None => return None,
                    Some(SseSession::Upstream { trace, .. }) => {
                        Ok(Existing::Upstream(trace.clone()))
                    }
                    Some(SseSession::Byok { in_tx, .. }) => Ok(Existing::Byok(in_tx.clone())),
                    Some(SseSession::Pending { ready }) => {
                        // Register while holding the lock so the state transition cannot
                        // race past the notification.
                        Err(ready.clone().notified_owned())
                    }
                }
            };
            match state {
                Ok(existing) => break existing,
                Err(notified) => notified.await,
            }
        };
        let frame = encode_raw_connect_frame(0, payload);
        match existing {
            Existing::Upstream(trace) => {
                trace.request(frame);
                Some(BidiAppendRoute::ForwardUpstream)
            }
            Existing::Byok(sender) => {
                // If the session already closed, treat tail appends as safely consumed.
                let _ = sender.send(Ok(frame)).await;
                Some(BidiAppendRoute::Handled)
            }
        }
    }

    pub async fn try_start_bidi_append(&self, request_id: &str, payload: &[u8]) -> BidiAppendRoute {
        let Ok(message) = RunInferenceClientMessage::decode(payload) else {
            return BidiAppendRoute::NotRunInference;
        };
        let Some(ClientMsg::RunRequest(run_request)) = message.message else {
            return BidiAppendRoute::NotRunInference;
        };
        let Some(requested_model) = run_request.requested_model.as_ref() else {
            return BidiAppendRoute::NotRunInference;
        };
        if run_request.conversation_id.is_empty() || requested_model.model_id.is_empty() {
            return BidiAppendRoute::NotRunInference;
        }
        // The route may be claimed by an SSE timeout while SQLite is busy.
        // Only the exact pending entry created here can start local inference.
        let ready = Arc::new(Notify::new());
        let reserved = {
            let mut sessions = self
                .sse_sessions
                .lock()
                .expect("RunInference SSE sessions lock poisoned");
            match sessions.entry(request_id.to_owned()) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(SseSession::Pending {
                        ready: ready.clone(),
                    });
                    true
                }
                std::collections::hash_map::Entry::Occupied(_) => false,
            }
        };
        if !reserved {
            return self
                .try_route_existing_bidi_append(request_id, payload)
                .await
                .unwrap_or(BidiAppendRoute::ForwardUpstream);
        }
        let _pending_guard = PendingGuard {
            sessions: self.sse_sessions.clone(),
            key: request_id.to_owned(),
            ready: ready.clone(),
        };

        let matched = match self.find_byok_model(&requested_model.model_id).await {
            Ok(model) => model,
            Err(error) => {
                tracing::error!(%error, request_id, "failed looking up BYOK model for RunInferenceSSE");
                None
            }
        };
        let frame = encode_raw_connect_frame(0, payload);
        let (model, trace, in_rx, byte_tx, session_in_tx) = {
            let mut sessions = self
                .sse_sessions
                .lock()
                .expect("RunInference SSE sessions lock poisoned");
            match sessions.get(request_id) {
                Some(SseSession::Pending { ready: current }) if Arc::ptr_eq(current, &ready) => {}
                Some(SseSession::Upstream { trace, .. }) => {
                    trace.request(frame);
                    return BidiAppendRoute::ForwardUpstream;
                }
                // An expired lookup must not affect a newer session with the same ID.
                _ => return BidiAppendRoute::ForwardUpstream,
            };
            let Some(model) = matched else {
                let trace = self.start_trace(
                    Some(request_id),
                    Some(&run_request.conversation_id),
                    "cursor_official",
                    Some(&requested_model.model_id),
                );
                trace.request(frame);
                sessions.insert(
                    request_id.to_owned(),
                    SseSession::Upstream {
                        phase: OfficialPhase::Waiting,
                        trace: trace.clone(),
                    },
                );
                drop(sessions);
                ready.notify_waiters();
                schedule_expiry(
                    &tokio::runtime::Handle::current(),
                    &self.sse_sessions,
                    request_id,
                    &trace,
                    OfficialPhase::Waiting,
                );
                self.sse_notify.notify_waiters();
                return BidiAppendRoute::ForwardUpstream;
            };
            let trace = self.start_local_trace(Some(request_id), &run_request, &model, "http1_sse");
            trace.request(frame);
            let (in_tx, in_rx) =
                mpsc::channel::<Result<Bytes, ProxyError>>(STREAM_CHANNEL_CAPACITY);
            let (byte_tx, byte_rx) =
                mpsc::channel::<Result<Bytes, ProxyError>>(STREAM_CHANNEL_CAPACITY);
            let session_in_tx = in_tx.downgrade();
            sessions.insert(
                request_id.to_owned(),
                SseSession::Byok {
                    in_tx,
                    out_rx: Some(byte_rx),
                },
            );
            (model, trace, in_rx, byte_tx, session_in_tx)
        };
        ready.notify_waiters();
        self.sse_notify.notify_waiters();
        self.start_byok_tasks(
            model,
            run_request,
            message.append_seq,
            ProxyBody::from_stream(ReceiverStream::new(in_rx)),
            ConnectFrameDecoder::default(),
            trace,
            byte_tx,
            Some((request_id.to_owned(), session_in_tx)),
        );
        BidiAppendRoute::Handled
    }

    pub async fn take_sse_route(&self, request_id: &str) -> SseRoute {
        let deadline = tokio::time::Instant::now() + SSE_ROUTE_WAIT;
        loop {
            let notified = self.sse_notify.notified();
            if let Some(route) = self.try_take_sse_route(request_id, false) {
                return route;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self
                    .try_take_sse_route(request_id, true)
                    .expect("timed out SSE route must be claimable");
            }
        }
    }

    fn try_take_sse_route(&self, request_id: &str, claim_official: bool) -> Option<SseRoute> {
        let mut sessions = self
            .sse_sessions
            .lock()
            .expect("RunInference SSE sessions lock poisoned");
        match sessions.get_mut(request_id) {
            Some(SseSession::Upstream { phase, trace }) => {
                if *phase != OfficialPhase::Waiting {
                    return Some(SseRoute::Conflict);
                }
                *phase = OfficialPhase::Active;
                Some(SseRoute::Official(
                    self.official_sse_trace(request_id, trace.clone()),
                ))
            }
            Some(SseSession::Byok { out_rx, .. }) => {
                let Some(rx) = out_rx.take() else {
                    return Some(SseRoute::Conflict);
                };
                let stream = ReceiverStream::new(rx)
                    .map(|item| item.map_err(|error| std::io::Error::other(error.to_string())));
                let response = axum::response::Response::builder()
                    .status(axum::http::StatusCode::OK)
                    .header(
                        axum::http::header::CONTENT_TYPE,
                        "application/connect+proto",
                    )
                    .header("x-cursor-agent-transport-mode", "http1_sse")
                    .body(axum::body::Body::from_stream(stream))
                    .expect("static RunInference SSE response");
                Some(SseRoute::Byok(response))
            }
            Some(SseSession::Pending { .. }) | None if !claim_official => None,
            Some(SseSession::Pending { .. }) | None => {
                let pending_ready = match sessions.get(request_id) {
                    Some(SseSession::Pending { ready }) => Some(ready.clone()),
                    _ => None,
                };
                let trace = self.start_trace(Some(request_id), None, "cursor_official", None);
                sessions.insert(
                    request_id.to_owned(),
                    SseSession::Upstream {
                        phase: OfficialPhase::Active,
                        trace: trace.clone(),
                    },
                );
                if let Some(ready) = pending_ready {
                    ready.notify_waiters();
                }
                Some(SseRoute::Official(
                    self.official_sse_trace(request_id, trace),
                ))
            }
        }
    }

    fn official_sse_trace(&self, request_id: &str, trace: CursorTraceRecorder) -> OfficialSseTrace {
        OfficialSseTrace {
            cleanup: Some(OfficialSseCleanup {
                runtime: tokio::runtime::Handle::current(),
                sessions: self.sse_sessions.clone(),
                key: request_id.to_owned(),
                trace: trace.clone(),
            }),
            trace,
        }
    }

    pub async fn handle(&self, request: Request<ProxyBody>) -> Response<ProxyBody> {
        let original_uri = request.uri().clone();
        let (parts, mut body) = request.into_parts();
        let mut decoder = ConnectFrameDecoder::default();

        let (first_flags, first_payload) = match read_first_frame(&mut body, &mut decoder).await {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                return bad_request("empty RunInference stream");
            }
            Err(error) => {
                tracing::warn!(%error, "failed reading first RunInference frame");
                return bad_request("invalid RunInference framing");
            }
        };

        let first_message = match decode_client_message(first_flags, &first_payload) {
            Ok(Some(message)) => message,
            Ok(None) => return connect_stream_response(empty_end_stream()),
            Err(error) => {
                tracing::warn!(%error, "failed decoding first RunInference frame");
                return bad_request("invalid RunInference protobuf");
            }
        };

        let client_request_id = parts
            .headers
            .get("x-request-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);

        let Some(ClientMsg::RunRequest(run_request)) = first_message.message.clone() else {
            let trace =
                self.start_trace(client_request_id.as_deref(), None, "cursor_official", None);
            return self
                .forward_upstream(
                    original_uri,
                    parts.headers,
                    first_flags,
                    first_payload,
                    decoder.into_remaining_bytes(),
                    body,
                    trace,
                )
                .await;
        };

        let model_id = run_request
            .requested_model
            .as_ref()
            .map(|model| model.model_id.as_str())
            .unwrap_or_default();
        let matched = match self.find_byok_model(model_id).await {
            Ok(model) => model,
            Err(error) => {
                tracing::error!(%error, model_id, "failed looking up BYOK model for RunInference");
                return bad_gateway("failed loading BYOK model catalog");
            }
        };

        match matched {
            Some(model) => {
                let trace = self.start_local_trace(
                    client_request_id.as_deref(),
                    &run_request,
                    &model,
                    "local_loop",
                );
                trace.request(encode_raw_connect_frame(first_flags, &first_payload));
                if !decoder.is_empty() {
                    trace.request(decoder.buffered_bytes());
                }
                self.handle_byok_run(
                    model,
                    run_request,
                    first_message.append_seq,
                    body,
                    decoder,
                    trace,
                )
            }
            None => {
                let trace = self.start_trace(
                    client_request_id.as_deref(),
                    Some(&run_request.conversation_id),
                    "cursor_official",
                    Some(model_id),
                );
                tracing::debug!(
                    request_id = trace.request_id(),
                    conversation_id = %run_request.conversation_id,
                    model_id,
                    "forwarding Cursor RunInference (local_loop) to official upstream over HTTP/2"
                );
                self.forward_upstream(
                    original_uri,
                    parts.headers,
                    first_flags,
                    first_payload,
                    decoder.into_remaining_bytes(),
                    body,
                    trace,
                )
                .await
            }
        }
    }

    async fn find_byok_model(&self, model_id: &str) -> crate::Result<Option<ModelConfig>> {
        if model_id.is_empty() {
            return Ok(None);
        }
        let models = self.store.models().await?;
        // Match only the synthetic `model_hash` published in AvailableModels so official
        // Cursor models sharing an upstream `model_id` string are never hijacked.
        Ok(models
            .into_iter()
            .find(|model| model.model_hash == model_id))
    }

    fn handle_byok_run(
        &self,
        model: ModelConfig,
        run_request: RunInferenceRunRequest,
        initial_client_seq: u64,
        body: ProxyBody,
        decoder: ConnectFrameDecoder,
        trace: CursorTraceRecorder,
    ) -> Response<ProxyBody> {
        let (byte_tx, byte_rx) =
            mpsc::channel::<Result<Bytes, ProxyError>>(STREAM_CHANNEL_CAPACITY);
        self.start_byok_tasks(
            model,
            run_request,
            initial_client_seq,
            body,
            decoder,
            trace,
            byte_tx,
            None,
        );
        connect_stream_response(ProxyBody::from_stream(ReceiverStream::new(byte_rx)))
    }

    #[allow(clippy::too_many_arguments)]
    fn start_byok_tasks(
        &self,
        model: ModelConfig,
        run_request: RunInferenceRunRequest,
        initial_client_seq: u64,
        body: ProxyBody,
        decoder: ConnectFrameDecoder,
        trace: CursorTraceRecorder,
        byte_tx: mpsc::Sender<Result<Bytes, ProxyError>>,
        sse_cleanup: Option<(String, mpsc::WeakSender<Result<Bytes, ProxyError>>)>,
    ) {
        let (msg_tx, msg_rx) = mpsc::channel::<ServerOutput>(STREAM_CHANNEL_CAPACITY);
        trace.set_http_status(200);
        let writer = tokio::spawn(run_server_writer(msg_rx, byte_tx, Some(trace.clone())));
        let provider = self.provider.clone();
        let retry_base_delay = self.retry_base_delay;
        let sessions = sse_cleanup.as_ref().map(|_| self.sse_sessions.clone());
        tokio::spawn(async move {
            let (end, last_invocation_error) = run_byok_session(
                provider,
                model,
                run_request,
                initial_client_seq,
                body,
                decoder,
                msg_tx,
                Some(trace.clone()),
                retry_base_delay,
            )
            .await;
            finish_local_trace(
                &trace,
                end,
                last_invocation_error,
                writer.await.unwrap_or(false),
            );
            if let (Some(sessions), Some((key, session_in_tx))) = (sessions, sse_cleanup) {
                if let Some(session_in_tx) = session_in_tx.upgrade() {
                    let mut sessions = sessions
                        .lock()
                        .expect("RunInference SSE sessions lock poisoned");
                    if matches!(
                        sessions.get(&key),
                        Some(SseSession::Byok { in_tx, .. }) if in_tx.same_channel(&session_in_tx)
                    ) {
                        sessions.remove(&key);
                    }
                }
            }
        });
    }

    /// Cursor's request id becomes the trace id when it is a UUID, so client logs map to traces.
    fn start_trace(
        &self,
        client_request_id: Option<&str>,
        conversation_id: Option<&str>,
        route: &str,
        model_id: Option<&str>,
    ) -> CursorTraceRecorder {
        let request_id = resolve_trace_request_id(client_request_id);
        CursorTraceRecorder::start(
            self.store.clone(),
            request_id,
            conversation_id.filter(|value| !value.is_empty()),
            route,
            model_id.filter(|value| !value.is_empty()),
        )
    }

    fn start_local_trace(
        &self,
        client_request_id: Option<&str>,
        run_request: &RunInferenceRunRequest,
        model: &ModelConfig,
        transport: &'static str,
    ) -> CursorTraceRecorder {
        let conversation_id =
            Some(run_request.conversation_id.as_str()).filter(|value| !value.is_empty());
        if run_request.prewarm {
            let request_id = resolve_trace_request_id(client_request_id);
            tracing::debug!(
                request_id = %request_id,
                conversation_id = %run_request.conversation_id,
                model_id = %model.model_id,
                model_hash = %model.model_hash,
                transport,
                prewarm = true,
                "accepted Cursor RunInference prewarm stream"
            );
            return CursorTraceRecorder::start_deferred(
                self.store.clone(),
                request_id,
                conversation_id,
                "local_byok",
                Some(&model.model_id),
            );
        }
        let trace = self.start_trace(
            client_request_id,
            conversation_id,
            "local_byok",
            Some(&model.model_id),
        );
        tracing::info!(
            request_id = trace.request_id(),
            conversation_id = %run_request.conversation_id,
            model_id = %model.model_id,
            model_hash = %model.model_hash,
            transport,
            "routing Cursor RunInference to BYOK provider"
        );
        trace
    }

    #[allow(clippy::too_many_arguments)]
    async fn forward_upstream(
        &self,
        original_uri: hudsucker::hyper::Uri,
        mut headers: HeaderMap,
        first_flags: u8,
        first_payload: Bytes,
        buffered_remainder: Bytes,
        body: ProxyBody,
        trace: CursorTraceRecorder,
    ) -> Response<ProxyBody> {
        let first_frame = encode_raw_connect_frame(first_flags, &first_payload);
        trace.request(first_frame.clone());
        if !buffered_remainder.is_empty() {
            trace.request(buffered_remainder.clone());
        }
        let mut trace_guard = CancelTraceOnDrop(Some(trace));

        let path = original_uri
            .path_and_query()
            .map_or(RUN_INFERENCE_PATH, |value| value.as_str());
        let host = original_uri.host().unwrap_or("api2.cursor.sh");
        let url = if proxy_host_allowed(host) {
            format!("https://{host}{path}")
        } else {
            format!("{CURSOR_UPSTREAM}{path}")
        };

        headers.remove(header::HOST);
        headers.remove(header::CONTENT_LENGTH);
        remove_hop_by_hop_headers(&mut headers);

        let client = match self.clients.cursor_client().await {
            Ok(client) => client,
            Err(error) => {
                let detail = crate::error::error_detail(&error);
                tracing::error!(error = %detail, "failed building HTTP/2 client for RunInference upstream");
                trace_guard.finish_error(format!("upstream client unavailable: {detail}"));
                return bad_gateway("upstream client unavailable");
            }
        };

        let prefix = if buffered_remainder.is_empty() {
            vec![Ok::<Bytes, std::io::Error>(first_frame)]
        } else {
            vec![
                Ok::<Bytes, std::io::Error>(first_frame),
                Ok::<Bytes, std::io::Error>(buffered_remainder),
            ]
        };
        let request_trace = trace_guard.clone_recorder();
        let outgoing =
            stream::iter(prefix).chain(body_data_stream(body).map(move |result| match result {
                Ok(bytes) => {
                    request_trace.request(bytes.clone());
                    Ok(bytes)
                }
                Err(error) => Err(std::io::Error::other(error.to_string())),
            }));

        let upstream = match client
            .post(url)
            .version(reqwest::Version::HTTP_2)
            .headers(headers)
            .body(reqwest::Body::wrap_stream(outgoing))
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) => {
                let detail = crate::error::error_detail(&error);
                tracing::error!(error = %detail, "Cursor RunInference upstream HTTP/2 request failed");
                trace_guard.finish_error(detail);
                return bad_gateway("upstream RunInference failed");
            }
        };

        let status = upstream.status();
        let mut response_headers = upstream.headers().clone();
        response_headers.remove(header::CONTENT_LENGTH);
        remove_hop_by_hop_headers(&mut response_headers);

        let trace = trace_guard.take();
        trace.response_started(status.as_u16());
        let response_stream = TracedUpstreamStream {
            inner: Box::pin(upstream.bytes_stream()),
            status,
            trace: Some(trace),
            _cleanup: None,
        };
        let mut response = Response::new(ProxyBody::from_stream(response_stream));
        *response.status_mut() = status;
        *response.headers_mut() = response_headers;
        response
    }
}

struct CancelTraceOnDrop(Option<CursorTraceRecorder>);

impl CancelTraceOnDrop {
    fn clone_recorder(&self) -> CursorTraceRecorder {
        self.0
            .as_ref()
            .expect("trace recorder not yet taken")
            .clone()
    }

    fn finish_error(&mut self, message: String) {
        if let Some(trace) = self.0.take() {
            trace.finish("error", Some(message));
        }
    }

    fn take(mut self) -> CursorTraceRecorder {
        self.0.take().expect("trace recorder not yet taken")
    }
}

impl Drop for CancelTraceOnDrop {
    fn drop(&mut self) {
        if let Some(trace) = self.0.take() {
            trace.finish("cancelled", None);
        }
    }
}

struct TracedUpstreamStream<S> {
    inner: Pin<Box<S>>,
    status: StatusCode,
    trace: Option<CursorTraceRecorder>,
    _cleanup: Option<OfficialSseCleanup>,
}

impl<S, E> Stream for TracedUpstreamStream<S>
where
    S: Stream<Item = Result<Bytes, E>>,
    E: std::error::Error + Send + Sync + 'static,
{
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                if let Some(trace) = &self.trace {
                    trace.response(chunk.clone());
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(error))) => {
                if let Some(trace) = self.trace.take() {
                    trace.finish("error", Some(error.to_string()));
                }
                self._cleanup = None;
                Poll::Ready(Some(Err(std::io::Error::other(error))))
            }
            Poll::Ready(None) => {
                if let Some(trace) = self.trace.take() {
                    if self.status.is_success() {
                        trace.finish("completed", None);
                    } else {
                        trace.finish(
                            "error",
                            Some(format!("upstream HTTP {}", self.status.as_u16())),
                        );
                    }
                }
                self._cleanup = None;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S> Drop for TracedUpstreamStream<S> {
    fn drop(&mut self) {
        if let Some(trace) = self.trace.take() {
            trace.finish("cancelled", None);
        }
    }
}

enum ServerOutput {
    Message(Box<ServerMsg>),
    End(Option<ConnectStreamError>),
}

impl ServerOutput {
    fn message(message: ServerMsg) -> Self {
        Self::Message(Box::new(message))
    }
}

fn resolve_trace_request_id(client_request_id: Option<&str>) -> String {
    client_request_id
        .and_then(|value| uuid::Uuid::parse_str(value).ok())
        .unwrap_or_else(uuid::Uuid::new_v4)
        .to_string()
}

/// Assigns strictly monotonic `seq` values from a single task so concurrent
/// `invoke_model` / `heartbeat` replies can never arrive out of order.
/// Returns whether the terminal END_STREAM frame reached the response body.
async fn run_server_writer(
    mut msg_rx: mpsc::Receiver<ServerOutput>,
    byte_tx: mpsc::Sender<Result<Bytes, ProxyError>>,
    trace: Option<CursorTraceRecorder>,
) -> bool {
    let mut seq: u64 = 1;
    loop {
        let item = tokio::select! {
            biased;
            () = byte_tx.closed() => break,
            item = msg_rx.recv() => match item {
                Some(item) => item,
                None => break,
            },
        };
        let (bytes, counts_as_first_response) = match item {
            ServerOutput::Message(message) => {
                let counts = counts_as_first_response(&message);
                let envelope = RunInferenceServerMessage {
                    message: Some(*message),
                    seq,
                };
                seq += 1;
                match encode_connect_frame(&envelope) {
                    Ok(bytes) => (bytes, counts),
                    Err(error) => {
                        tracing::error!(%error, "failed encoding RunInference server frame");
                        break;
                    }
                }
            }
            ServerOutput::End(error) => {
                let encoded = match error {
                    Some(error) => encode_error_end_stream(&error),
                    None => Ok(encode_end_stream()),
                };
                return match encoded {
                    Ok(bytes) => {
                        let sent = byte_tx.send(Ok(bytes.clone())).await.is_ok();
                        if sent {
                            if let Some(trace) = &trace {
                                trace.response_control(bytes);
                            }
                        }
                        sent
                    }
                    Err(error) => {
                        tracing::error!(%error, "failed encoding RunInference end frame");
                        false
                    }
                };
            }
        };
        if byte_tx.send(Ok(bytes.clone())).await.is_err() {
            break;
        }
        if let Some(trace) = &trace {
            if counts_as_first_response {
                trace.response(bytes);
            } else {
                trace.response_control(bytes);
            }
        }
    }
    false
}

fn counts_as_first_response(message: &ServerMsg) -> bool {
    match message {
        ServerMsg::RunReady(_) | ServerMsg::Heartbeat(_) | ServerMsg::SubagentModelsResolved(_) => {
            false
        }
        ServerMsg::InvocationResponse(response) => !matches!(
            response
                .response
                .as_ref()
                .and_then(|inner| inner.response.as_ref()),
            Some(super::codec::inference_stream_response::Response::InvocationId(_))
        ),
        ServerMsg::InvocationEnd(_) => true,
    }
}

fn finish_local_trace(
    trace: &CursorTraceRecorder,
    end: SessionEnd,
    last_invocation_error: Option<String>,
    terminal_sent: bool,
) {
    match end {
        SessionEnd::ProtocolError(error) => trace.finish("error", Some(error.to_string())),
        _ if last_invocation_error.is_some() => trace.finish("error", last_invocation_error),
        SessionEnd::FinishRun { aborted: true, .. } | SessionEnd::ResponseClosed => {
            trace.finish("cancelled", None)
        }
        _ if !terminal_sent => trace.finish("cancelled", None),
        _ => trace.finish("completed", None),
    }
}

type ActiveInvocations = Arc<Mutex<HashMap<String, Arc<CancellationToken>>>>;
type LastInvocationError = Arc<Mutex<Option<String>>>;

struct PrimeGuard(Option<watch::Sender<bool>>);

impl PrimeGuard {
    fn mark_primed(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(true);
        }
    }
}

impl Drop for PrimeGuard {
    fn drop(&mut self) {
        self.mark_primed();
    }
}

enum FirstCallGate {
    Prime(PrimeGuard),
    Wait(watch::Receiver<bool>),
}

fn retry_delay(error: &crate::Error, retries_done: u32, base_delay: Duration) -> Duration {
    base_delay
        .saturating_mul(1 << retries_done.min(MAX_INVOCATION_RETRIES))
        .max(error.retry_after().unwrap_or_default())
}

fn should_retry_invocation(
    error: &crate::Error,
    output_sent: bool,
    retries_done: u32,
    base_delay: Duration,
) -> Option<Duration> {
    if output_sent || !error.is_retryable() || retries_done >= MAX_INVOCATION_RETRIES {
        return None;
    }
    let delay = retry_delay(error, retries_done, base_delay);
    (delay <= MAX_RETRY_DELAY).then_some(delay)
}

enum SessionEnd {
    FinishRun {
        aborted: bool,
        turn_completed: Option<bool>,
    },
    ClientEndStream,
    RequestEof,
    ResponseClosed,
    ProtocolError(crate::Error),
}

#[allow(clippy::too_many_arguments)]
async fn run_byok_session(
    provider: Arc<dyn Provider>,
    model: ModelConfig,
    run_request: RunInferenceRunRequest,
    initial_client_seq: u64,
    body: ProxyBody,
    mut decoder: ConnectFrameDecoder,
    tx: mpsc::Sender<ServerOutput>,
    trace: Option<CursorTraceRecorder>,
    retry_base_delay: Duration,
) -> (SessionEnd, Option<String>) {
    let last_client_seq = Arc::new(AtomicU64::new(initial_client_seq));
    let last_invocation_error: LastInvocationError = Arc::new(Mutex::new(None));
    let run_id = trace
        .as_ref()
        .map(|trace| trace.request_id().to_owned())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let conversation_id = run_request.conversation_id.clone();
    let prompt_cache_key = run_request.prompt_cache_key.clone();

    let resolved_model =
        run_request
            .requested_model
            .clone()
            .unwrap_or_else(|| InferenceRequestedModel {
                model_id: model.model_hash.clone(),
                max_mode: false,
                parameters: Vec::new(),
                built_in_model: false,
            });

    let ready = RunInferenceRunReady {
        resolved_model: Some(resolved_model.clone()),
        supports_self_summary: true,
        routed_model_display_name: Some(model.display_name.clone()),
        prompt_model_metadata: Some(RunInferencePromptModelMetadata {
            vendor: model.model_type.as_str().into(),
            prompt_version: "latest".into(),
            agent_token_limit: Some(resolved_context_window_tokens(
                selected_context_window_tokens(&model, &resolved_model),
            )),
            persona: "anonymous".into(),
            // Omit `effort_level`: Cursor/Grok's `[effort-level-middleware]` injects an internal
            // numeric `<system_reminder>Apply effort level 15/17...</system_reminder>` into user
            // messages whenever this field is set, while BYOK passes effort via provider API params.
            effort_level: None,
            supports_assistant_message_prefill: false,
            enable_line_numbers: true,
            self_identity_name: model.display_name.clone(),
            ..super::metadata::local_loop_defaults()
        }),
        accepts_client_heartbeat: true,
        accepts_agent_events: true,
        kv_blob_telemetry_enabled: false,
        agent_run_request_log_requested: false,
        accepts_aborted_finish: true,
        accepts_subagent_model_resolution: false,
        accepts_tool_call_events: false,
        accepts_client_first_call_timings: false,
        config_fingerprint: Vec::new(),
        accepts_delta_invocations: false,
        accepts_client_first_call_timings_on_heartbeat: false,
        routing_conversation_unread: false,
        accepts_delta_base_seeds: false,
    };

    if tx
        .send(ServerOutput::message(ServerMsg::RunReady(ready)))
        .await
        .is_err()
    {
        return (SessionEnd::ResponseClosed, None);
    }

    let active_invocations: ActiveInvocations = Arc::new(Mutex::new(HashMap::new()));
    let mut invocation_counts: HashMap<String, u32> = HashMap::new();
    let mut call_index: u64 = 0;
    let (first_call_primed_tx, first_call_primed_rx) = watch::channel(false);
    let mut first_call_primed_tx = Some(first_call_primed_tx);
    let mut incoming = body_data_stream(body);

    // Drain the decoder before awaiting more input, including bytes buffered
    // alongside RunRequest. The writer closing its receiver also wakes an
    // idle session, without requiring another client or provider message.
    let end = loop {
        if tx.is_closed() {
            break SessionEnd::ResponseClosed;
        }
        match decoder.next_frame() {
            Ok(Some((flags, payload))) => {
                if let Some(end) = handle_client_frame(
                    flags,
                    payload,
                    &provider,
                    &model,
                    &resolved_model,
                    &run_id,
                    &conversation_id,
                    prompt_cache_key.as_deref(),
                    &mut call_index,
                    &mut first_call_primed_tx,
                    &first_call_primed_rx,
                    &mut invocation_counts,
                    &active_invocations,
                    &last_invocation_error,
                    &tx,
                    &last_client_seq,
                    trace.as_ref(),
                    retry_base_delay,
                )
                .await
                {
                    break end;
                }
            }
            Err(error) => break SessionEnd::ProtocolError(error),
            Ok(None) => {
                let chunk = tokio::select! {
                    biased;
                    () = tx.closed() => break SessionEnd::ResponseClosed,
                    chunk = incoming.next() => chunk,
                };
                match chunk {
                    Some(Ok(bytes)) => {
                        if let Some(trace) = &trace {
                            trace.request(bytes.clone());
                        }
                        decoder.push(&bytes);
                    }
                    Some(Err(error)) => {
                        break SessionEnd::ProtocolError(crate::Error::Protocol(format!(
                            "RunInference request body error: {error}"
                        )))
                    }
                    None if !decoder.is_empty() => {
                        break SessionEnd::ProtocolError(crate::Error::Protocol(
                            "truncated RunInference Connect frame".into(),
                        ))
                    }
                    None => break SessionEnd::RequestEof,
                }
            }
        }
    };

    cancel_all(&active_invocations);
    let error = match &end {
        SessionEnd::ResponseClosed => {
            return (
                end,
                last_invocation_error
                    .lock()
                    .expect("last invocation error lock poisoned")
                    .clone(),
            );
        }
        SessionEnd::ProtocolError(error) => {
            tracing::warn!(%error, "invalid RunInference client stream");
            Some(ConnectStreamError {
                code: ConnectCode::InvalidArgument,
                message: error.to_string(),
                details: Vec::new(),
            })
        }
        SessionEnd::FinishRun {
            aborted,
            turn_completed,
        } => {
            tracing::debug!(aborted, ?turn_completed, "RunInference client finished run");
            None
        }
        SessionEnd::ClientEndStream | SessionEnd::RequestEof => None,
    };
    let _ = tx.send(ServerOutput::End(error)).await;
    let recorded_error = last_invocation_error
        .lock()
        .expect("last invocation error lock poisoned")
        .clone();
    (end, recorded_error)
}

#[allow(clippy::too_many_arguments)]
async fn handle_client_frame(
    flags: u8,
    payload: Bytes,
    provider: &Arc<dyn Provider>,
    model: &ModelConfig,
    requested_model: &InferenceRequestedModel,
    run_id: &str,
    conversation_id: &str,
    prompt_cache_key: Option<&str>,
    call_index: &mut u64,
    first_call_primed_tx: &mut Option<watch::Sender<bool>>,
    first_call_primed_rx: &watch::Receiver<bool>,
    invocation_counts: &mut HashMap<String, u32>,
    active_invocations: &ActiveInvocations,
    last_invocation_error: &LastInvocationError,
    tx: &mpsc::Sender<ServerOutput>,
    last_client_seq: &Arc<AtomicU64>,
    trace: Option<&CursorTraceRecorder>,
    retry_base_delay: Duration,
) -> Option<SessionEnd> {
    let message = match decode_client_message(flags, &payload) {
        Ok(Some(message)) => message,
        Ok(None) => return Some(SessionEnd::ClientEndStream),
        Err(error) => return Some(SessionEnd::ProtocolError(error)),
    };

    if message.append_seq > 0 {
        last_client_seq.store(message.append_seq, Ordering::Release);
    }

    match message.message {
        Some(ClientMsg::InvokeModel(invoke)) => {
            if let Some(trace) = trace {
                if trace.activate() {
                    tracing::info!(
                        request_id = trace.request_id(),
                        conversation_id,
                        model_id = %model.model_id,
                        model_hash = %model.model_hash,
                        prewarm = true,
                        "routing adopted prewarm Cursor RunInference to BYOK provider"
                    );
                }
            }
            let invocation_id = invoke.invocation_id.clone();
            let seen = invocation_counts
                .entry(invocation_id.clone())
                .and_modify(|count| *count += 1)
                .or_insert(0);
            let base_call_id = if *seen == 0 {
                invocation_id.clone()
            } else {
                format!("{invocation_id}#dup-{seen}")
            };
            let cancel = Arc::new(CancellationToken::new());
            let previous = active_invocations
                .lock()
                .expect("active invocations lock poisoned")
                .insert(invocation_id, cancel.clone());
            if let Some(previous) = previous {
                previous.cancel();
            }
            let current_index = *call_index;
            *call_index += 1;
            let first_call_gate = if let Some(prime_tx) = first_call_primed_tx.take() {
                FirstCallGate::Prime(PrimeGuard(Some(prime_tx)))
            } else {
                FirstCallGate::Wait(first_call_primed_rx.clone())
            };
            let provider = provider.clone();
            let model = model.clone();
            let tx = tx.clone();
            let active = active_invocations.clone();
            let last_error = last_invocation_error.clone();
            let run_id = run_id.to_owned();
            let conversation_id = conversation_id.to_owned();
            let prompt_cache_key = prompt_cache_key.map(str::to_owned);
            let requested_model = requested_model.clone();
            tokio::spawn(async move {
                execute_invocation(
                    provider,
                    model,
                    requested_model,
                    run_id,
                    conversation_id,
                    base_call_id,
                    prompt_cache_key,
                    invoke,
                    current_index,
                    first_call_gate,
                    cancel,
                    active,
                    last_error,
                    tx,
                    retry_base_delay,
                )
                .await;
            });
            None
        }
        Some(ClientMsg::CancelInvocation(cancel)) => {
            let token = active_invocations
                .lock()
                .expect("active invocations lock poisoned")
                .remove(&cancel.invocation_id);
            if let Some(token) = token {
                token.cancel();
            }
            None
        }
        Some(ClientMsg::FinishRun(finish)) => Some(SessionEnd::FinishRun {
            aborted: finish.aborted,
            turn_completed: finish.turn_completed,
        }),
        Some(ClientMsg::ClientHeartbeat(_)) => tx
            .send(ServerOutput::message(ServerMsg::Heartbeat(
                RunInferenceHeartbeat {
                    accepts_speculative_invocations: false,
                    accepts_compressed_speculative_invocations: false,
                    client_seq_acked: last_client_seq.load(Ordering::Acquire),
                },
            )))
            .await
            .err()
            .map(|_| SessionEnd::ResponseClosed),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_invocation(
    provider: Arc<dyn Provider>,
    model: ModelConfig,
    requested_model: InferenceRequestedModel,
    run_id: String,
    conversation_id: String,
    base_call_id: String,
    prompt_cache_key: Option<String>,
    invoke: RunInferenceInvokeModel,
    provider_call_index: u64,
    first_call_gate: FirstCallGate,
    cancel: Arc<CancellationToken>,
    active_invocations: ActiveInvocations,
    last_invocation_error: LastInvocationError,
    tx: mpsc::Sender<ServerOutput>,
    retry_base_delay: Duration,
) {
    let invocation_id = invoke.invocation_id;
    let purpose = invoke.purpose;
    let Some(request) = invoke.request else {
        remove_active_if_current(&active_invocations, &invocation_id, &cancel);
        let message = "delta/compressed RunInference invocations are disabled".to_owned();
        *last_invocation_error
            .lock()
            .expect("last invocation error lock poisoned") = Some(message.clone());
        let _ = tx
            .send(ServerOutput::message(ServerMsg::InvocationEnd(
                RunInferenceInvocationEnd {
                    invocation_id,
                    error: Some(RunInferenceInvocationError {
                        code: 3,
                        message,
                        details: Vec::new(),
                    }),
                },
            )))
            .await;
        return;
    };

    // Echo the invocation id up front so Cursor does not generate a random UUID and log a mismatch.
    if tx
        .send(ServerOutput::message(ServerMsg::InvocationResponse(
            RunInferenceInvocationResponse {
                invocation_id: invocation_id.clone(),
                response: Some(ResponseTranslator::invocation_id_response(
                    invocation_id.clone(),
                )),
            },
        )))
        .await
        .is_err()
    {
        cancel.cancel();
        remove_active_if_current(&active_invocations, &invocation_id, &cancel);
        return;
    }

    // If a concurrent follow-up invocation (such as Cursor's pre-stream background
    // self-summary) arrives while the first invocation is still prefilling a cold
    // prompt cache, wait until the first invocation receives its first provider event
    // (or finishes) so both do not pay full uncached input tokens in parallel.
    let mut first_call_prime = match first_call_gate {
        FirstCallGate::Prime(guard) => Some(guard),
        FirstCallGate::Wait(mut rx) => {
            if !*rx.borrow() {
                let cancelled = tokio::select! {
                    biased;
                    () = cancel.cancelled() => true,
                    _ = async {
                        let _ = rx.wait_for(|primed| *primed).await;
                    } => false,
                };
                if cancelled {
                    remove_active_if_current(&active_invocations, &invocation_id, &cancel);
                    let _ = tx
                        .send(ServerOutput::message(ServerMsg::InvocationEnd(
                            RunInferenceInvocationEnd {
                                invocation_id,
                                error: Some(RunInferenceInvocationError {
                                    code: 1, // Connect Code.Canceled
                                    message: "Invocation canceled".into(),
                                    details: Vec::new(),
                                }),
                            },
                        )))
                        .await;
                    return;
                }
            }
            None
        }
    };

    let mut error_out = None;
    'retry: for attempt in 0..=MAX_INVOCATION_RETRIES {
        let call_id = if attempt == 0 {
            base_call_id.clone()
        } else {
            format!("{base_call_id}#retry-{attempt}")
        };
        let invocation = to_model_invocation(
            &run_id,
            &conversation_id,
            &call_id,
            provider_call_index,
            purpose,
            prompt_cache_key.as_deref(),
            &model,
            &request,
            Some(&requested_model),
        );
        let mut translator =
            ResponseTranslator::new(invocation.request.model.context_window_tokens);
        let mut stream = provider.stream(invocation, (*cancel).clone());
        let mut output_sent = false;

        loop {
            let item = tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    error_out = Some(RunInferenceInvocationError {
                        code: 1, // Connect Code.Canceled
                        message: "Invocation canceled".into(),
                        details: Vec::new(),
                    });
                    break 'retry;
                },
                next = stream.next() => match next {
                    Some(item) => item,
                    None => {
                        if cancel.is_cancelled() {
                            error_out = Some(RunInferenceInvocationError {
                                code: 1, // Connect Code.Canceled
                                message: "Invocation canceled".into(),
                                details: Vec::new(),
                            });
                        } else {
                            *last_invocation_error
                                .lock()
                                .expect("last invocation error lock poisoned") = None;
                        }
                        break 'retry;
                    }
                },
            };
            match item {
                Ok(event) => {
                    if let Some(guard) = first_call_prime.as_mut() {
                        guard.mark_primed();
                    }
                    let done = matches!(event, ModelEvent::Done(_));
                    let translated = translator.translate(event);
                    if !translated.is_empty() {
                        output_sent = true;
                    }
                    for response in translated {
                        if tx
                            .send(ServerOutput::message(ServerMsg::InvocationResponse(
                                RunInferenceInvocationResponse {
                                    invocation_id: invocation_id.clone(),
                                    response: Some(response),
                                },
                            )))
                            .await
                            .is_err()
                        {
                            cancel.cancel();
                            remove_active_if_current(&active_invocations, &invocation_id, &cancel);
                            return;
                        }
                    }
                    if done {
                        *last_invocation_error
                            .lock()
                            .expect("last invocation error lock poisoned") = None;
                        break 'retry;
                    }
                }
                Err(error) => {
                    if let Some(delay) =
                        should_retry_invocation(&error, output_sent, attempt, retry_base_delay)
                    {
                        drop(stream);
                        tracing::warn!(
                            run_id = %run_id,
                            conversation_id = %conversation_id,
                            invocation_id = %invocation_id,
                            attempt = attempt + 1,
                            max_retries = MAX_INVOCATION_RETRIES,
                            delay_ms = delay.as_millis() as u64,
                            %error,
                            "retrying transient RunInference provider error"
                        );
                        tokio::select! {
                            biased;
                            () = cancel.cancelled() => {
                                error_out = Some(RunInferenceInvocationError {
                                    code: 1, // Connect Code.Canceled
                                    message: "Invocation canceled".into(),
                                    details: Vec::new(),
                                });
                                break 'retry;
                            }
                            () = tx.closed() => {
                                cancel.cancel();
                                remove_active_if_current(&active_invocations, &invocation_id, &cancel);
                                return;
                            }
                            () = tokio::time::sleep(delay) => {}
                        }
                        continue 'retry;
                    }
                    let (stream_error, invocation_error) =
                        ResponseTranslator::classify_error(&error);
                    let error_message = error.to_string();
                    tracing::error!(
                        run_id = %run_id,
                        conversation_id = %conversation_id,
                        invocation_id = %invocation_id,
                        attempts = attempt + 1,
                        output_sent,
                        connect_code = invocation_error.as_ref().map(|err| err.code),
                        %error,
                        "RunInference invocation failed"
                    );
                    *last_invocation_error
                        .lock()
                        .expect("last invocation error lock poisoned") = Some(error_message);
                    let _ = tx
                        .send(ServerOutput::message(ServerMsg::InvocationResponse(
                            RunInferenceInvocationResponse {
                                invocation_id: invocation_id.clone(),
                                response: Some(stream_error),
                            },
                        )))
                        .await;
                    error_out = invocation_error;
                    break 'retry;
                }
            }
        }
    }

    remove_active_if_current(&active_invocations, &invocation_id, &cancel);
    let _ = tx
        .send(ServerOutput::message(ServerMsg::InvocationEnd(
            RunInferenceInvocationEnd {
                invocation_id,
                error: error_out,
            },
        )))
        .await;
}

// A timer only owns the exact request generation and phase that scheduled it.
// Active streams never expire, and a late timer cannot remove a reused ID.
fn schedule_expiry(
    runtime: &tokio::runtime::Handle,
    sessions: &SseSessions,
    key: &str,
    trace: &CursorTraceRecorder,
    phase: OfficialPhase,
) {
    let sessions = Arc::downgrade(sessions);
    let key = key.to_owned();
    let trace = trace.clone();
    runtime.spawn(async move {
        tokio::time::sleep(UPSTREAM_SSE_TTL).await;
        if let Some(sessions) = sessions.upgrade() {
            expire_official(&sessions, &key, &trace, phase);
        }
    });
}

fn expire_official(
    sessions: &SseSessions,
    key: &str,
    trace: &CursorTraceRecorder,
    phase: OfficialPhase,
) {
    let mut sessions = sessions
        .lock()
        .expect("RunInference SSE sessions lock poisoned");
    if matches!(sessions.get(key), Some(SseSession::Upstream {phase: current, trace: owner})
        if *current == phase && owner.same_trace(trace))
    {
        sessions.remove(key);
        if phase == OfficialPhase::Waiting {
            trace.finish("cancelled", None);
        }
    }
}

fn selected_context_window_tokens(
    model: &ModelConfig,
    requested: &InferenceRequestedModel,
) -> Option<u64> {
    requested
        .parameters
        .iter()
        .find(|parameter| parameter.id == "context")
        .and_then(|parameter| crate::model::parse_token_count(&parameter.value))
        .or(model.context_window_tokens)
}

fn remove_active_if_current(
    active: &ActiveInvocations,
    invocation_id: &str,
    token: &Arc<CancellationToken>,
) {
    let mut map = active.lock().expect("active invocations lock poisoned");
    if map
        .get(invocation_id)
        .is_some_and(|current| Arc::ptr_eq(current, token))
    {
        map.remove(invocation_id);
    }
}

fn cancel_all(active: &ActiveInvocations) {
    let mut map = active.lock().expect("active invocations lock poisoned");
    for (_, token) in map.drain() {
        token.cancel();
    }
}

async fn read_first_frame(
    body: &mut ProxyBody,
    decoder: &mut ConnectFrameDecoder,
) -> crate::Result<Option<(u8, Bytes)>> {
    loop {
        if let Some(frame) = decoder.next_frame()? {
            return Ok(Some(frame));
        }
        let next = futures_util::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await;
        match next {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    decoder.push(&data);
                }
            }
            Some(Err(error)) => {
                return Err(crate::Error::Protocol(format!(
                    "RunInference request body error: {error}"
                )));
            }
            None if !decoder.is_empty() => {
                return Err(crate::Error::Protocol(
                    "truncated RunInference Connect frame".into(),
                ));
            }
            None => return Ok(None),
        }
    }
}

fn connect_stream_response(body: ProxyBody) -> Response<ProxyBody> {
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/connect+proto"),
    );
    response
}

fn empty_end_stream() -> ProxyBody {
    ProxyBody::from(encode_end_stream())
}

fn bad_request(message: &'static str) -> Response<ProxyBody> {
    let mut response = Response::new(ProxyBody::from(message));
    *response.status_mut() = StatusCode::BAD_REQUEST;
    response
}

fn bad_gateway(message: &'static str) -> Response<ProxyBody> {
    let mut response = Response::new(ProxyBody::from(message));
    *response.status_mut() = StatusCode::BAD_GATEWAY;
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cursor::inference::codec::{
            run_inference_client_message::Message as ClientMsg,
            run_inference_server_message::Message as ServerMsg, InferenceCoreMessage,
            InferenceMessageRole, InferenceStreamRequest, RunInferenceCancelInvocation,
            RunInferenceClientMessage, RunInferenceFinishRun, END_STREAM_FLAG,
        },
        model::{ModelInvocation, ModelType, Usage},
        provider::ProviderStream,
    };
    use prost::Message;

    struct MockProvider;

    impl Provider for MockProvider {
        fn stream(
            &self,
            _invocation: ModelInvocation,
            _cancellation: CancellationToken,
        ) -> ProviderStream {
            Box::pin(stream::iter(vec![
                Ok(ModelEvent::TextDelta("hello".into())),
                Ok(ModelEvent::TextEnd),
                Ok(ModelEvent::Usage(Usage {
                    input_tokens: Some(12),
                    output_tokens: Some(4),
                    total_tokens: Some(16),
                    ..Default::default()
                })),
                Ok(ModelEvent::Done(crate::provider::FinishReason::Stop)),
            ]))
        }
    }

    fn test_model() -> ModelConfig {
        ModelConfig {
            model_hash: "byok-1".into(),
            sort_order: 0,
            display_name: "BYOK 1".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: "https://example.com".into(),
            use_full_url: false,
            api_key: "k".into(),
            tooltip_data: String::new(),
            model_id: "gpt-test".into(),
            reasoning_effort: None,
            openai_endpoint: "/v1/responses".into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: Some(128_000),
            max_completion_tokens: Some(4096),
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }

    const TEST_TIMEOUT: Duration = Duration::from_secs(2);

    struct PendingProvider(mpsc::UnboundedSender<CancellationToken>);

    impl Provider for PendingProvider {
        fn stream(
            &self,
            _invocation: ModelInvocation,
            cancellation: CancellationToken,
        ) -> ProviderStream {
            self.0.send(cancellation).unwrap();
            Box::pin(stream::pending())
        }
    }

    fn invocation_message() -> RunInferenceClientMessage {
        RunInferenceClientMessage {
            message: Some(ClientMsg::InvokeModel(RunInferenceInvokeModel {
                invocation_id: "pending-invocation".into(),
                request: Some(InferenceStreamRequest::default()),
                ..Default::default()
            })),
            append_seq: 2,
        }
    }

    fn finish_message(aborted: bool) -> RunInferenceClientMessage {
        RunInferenceClientMessage {
            message: Some(ClientMsg::FinishRun(RunInferenceFinishRun {
                aborted,
                turn_completed: Some(!aborted),
            })),
            append_seq: 3,
        }
    }

    async fn receive<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
        tokio::time::timeout(TEST_TIMEOUT, rx.recv())
            .await
            .expect("timed out awaiting provider invocation")
            .unwrap()
    }

    async fn next_output(
        rx: &mut (impl Stream<Item = Result<Bytes, ProxyError>> + Unpin),
    ) -> Bytes {
        tokio::time::timeout(TEST_TIMEOUT, rx.next())
            .await
            .expect("timed out awaiting output")
            .expect("missing output frame")
            .unwrap()
    }

    async fn final_frame_error_code(
        mut output: impl Stream<Item = Result<Bytes, ProxyError>> + Unpin,
    ) -> Option<String> {
        let mut decoder = ConnectFrameDecoder::default();
        let mut terminal = false;
        let mut error_code = None;
        tokio::time::timeout(TEST_TIMEOUT, async {
            while let Some(chunk) = output.next().await {
                decoder.push(&chunk.unwrap());
                while let Some((flags, payload)) = decoder.next_frame().unwrap() {
                    assert!(!terminal, "unexpected frame after END_STREAM");
                    if flags == END_STREAM_FLAG {
                        terminal = true;
                        let end: serde_json::Value = serde_json::from_slice(&payload).unwrap();
                        error_code = end["error"]["code"].as_str().map(str::to_owned);
                        if error_code.is_none() {
                            assert_eq!(end, serde_json::json!({}));
                        }
                    }
                }
            }
        })
        .await
        .expect("response did not close");
        assert!(terminal, "missing END_STREAM");
        assert!(decoder.is_empty());
        error_code
    }

    async fn assert_final_frame(
        output: impl Stream<Item = Result<Bytes, ProxyError>> + Unpin,
        expected_code: Option<&str>,
    ) {
        assert_eq!(
            final_frame_error_code(output).await.as_deref(),
            expected_code
        );
    }

    #[tokio::test]
    async fn writer_stops_at_terminal_frame_even_with_more_messages_queued() {
        let (msg_tx, msg_rx) = mpsc::channel(8);
        let (byte_tx, byte_rx) = mpsc::channel(8);
        msg_tx.send(ServerOutput::End(None)).await.unwrap();
        msg_tx
            .send(ServerOutput::message(ServerMsg::Heartbeat(
                RunInferenceHeartbeat::default(),
            )))
            .await
            .unwrap();
        let writer = tokio::spawn(run_server_writer(msg_rx, byte_tx, None));
        assert_final_frame(ReceiverStream::new(byte_rx), None).await;
        writer.await.unwrap();
        assert!(msg_tx.is_closed());
    }

    #[tokio::test]
    async fn dropping_http2_response_cancels_idle_and_pending_sessions() {
        for pending in [false, true] {
            let (started_tx, mut started_rx) = mpsc::unbounded_channel();
            let (_dir, service, start) = test_service(Arc::new(PendingProvider(started_tx))).await;
            let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
            in_tx
                .send(Ok(encode_connect_frame(&start).unwrap()))
                .await
                .unwrap();
            let response = service
                .handle(Request::new(ProxyBody::from_stream(ReceiverStream::new(
                    in_rx,
                ))))
                .await;
            assert_eq!(response.status(), StatusCode::OK);
            let mut output = body_data_stream(response.into_body());
            next_output(&mut output).await;
            let cancellation = if pending {
                in_tx
                    .send(Ok(encode_connect_frame(&invocation_message()).unwrap()))
                    .await
                    .unwrap();
                Some(receive(&mut started_rx).await)
            } else {
                None
            };
            drop(output);
            if let Some(token) = cancellation {
                tokio::time::timeout(TEST_TIMEOUT, token.cancelled())
                    .await
                    .expect("provider not canceled");
            }
            tokio::time::timeout(TEST_TIMEOUT, in_tx.closed())
                .await
                .expect("HTTP/2 session still waiting for input");
        }
    }

    #[tokio::test]
    async fn dropping_sse_response_cancels_idle_and_pending_sessions() {
        for pending in [false, true] {
            let (started_tx, mut started_rx) = mpsc::unbounded_channel();
            let (_dir, service, start) = test_service(Arc::new(PendingProvider(started_tx))).await;
            assert!(matches!(
                service
                    .try_start_bidi_append("req-drop", &start.encode_to_vec())
                    .await,
                BidiAppendRoute::Handled
            ));
            let SseRoute::Byok(response) = service.take_sse_route("req-drop").await else {
                panic!("expected BYOK SSE route");
            };
            let mut response = response.into_body();
            let frame = tokio::time::timeout(
                TEST_TIMEOUT,
                futures_util::future::poll_fn(|cx| Pin::new(&mut response).poll_frame(cx)),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            assert!(frame.is_data());
            let in_tx = {
                let sessions = service.sse_sessions.lock().unwrap();
                let SseSession::Byok { in_tx, .. } = sessions.get("req-drop").unwrap() else {
                    panic!("expected BYOK session")
                };
                in_tx.clone()
            };
            let cancellation = if pending {
                assert!(matches!(
                    service
                        .try_route_existing_bidi_append(
                            "req-drop",
                            &invocation_message().encode_to_vec()
                        )
                        .await,
                    Some(BidiAppendRoute::Handled)
                ));
                Some(receive(&mut started_rx).await)
            } else {
                None
            };
            drop(response);
            if let Some(token) = cancellation {
                tokio::time::timeout(TEST_TIMEOUT, token.cancelled())
                    .await
                    .expect("provider not canceled");
            }
            tokio::time::timeout(TEST_TIMEOUT, in_tx.closed())
                .await
                .expect("SSE session still waiting for input");
            tokio::time::timeout(TEST_TIMEOUT, async {
                while service
                    .sse_sessions
                    .lock()
                    .unwrap()
                    .contains_key("req-drop")
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("SSE session not removed");
        }
    }

    #[tokio::test]
    async fn malformed_requests_end_with_protocol_error() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        for (name, chunk) in [
            ("invalid flags", Ok(encode_raw_connect_frame(0x80, b""))),
            ("invalid protobuf", Ok(encode_raw_connect_frame(0, &[0xff]))),
            ("invalid gzip", Ok(encode_raw_connect_frame(1, b"bad gzip"))),
            ("truncated envelope", Ok(Bytes::from_static(&[0, 0, 0]))),
            (
                "truncated payload",
                Ok(Bytes::from_static(&[0, 0, 0, 0, 2, 0])),
            ),
            (
                "body error",
                Err(ProxyError::Io(std::io::Error::other("body failed"))),
            ),
        ] {
            let response = service
                .handle(Request::new(ProxyBody::from_stream(stream::iter([
                    Ok(encode_connect_frame(&start).unwrap()),
                    chunk,
                ]))))
                .await;
            assert_eq!(response.status(), StatusCode::OK, "{name}");
            assert_eq!(
                final_frame_error_code(body_data_stream(response.into_body()))
                    .await
                    .as_deref(),
                Some("invalid_argument"),
                "{name}",
            );
        }
    }

    #[tokio::test]
    async fn http2_byok_run_records_trace_under_client_request_id() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let request_id = "6f1c2b9e-4d5a-4e8f-9a0b-1c2d3e4f5a6b";
        let mut request = Request::new(ProxyBody::from_stream(stream::iter([
            Ok::<_, ProxyError>(encode_connect_frame(&start).unwrap()),
            Ok(encode_connect_frame(&finish_message(false)).unwrap()),
        ])));
        request
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static(request_id));
        let response = service.handle(request).await;
        assert_final_frame(body_data_stream(response.into_body()), None).await;
        let trace = tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                if let Some(trace) = service.store.cursor_trace(request_id).await.unwrap() {
                    if trace.status != "running" {
                        return trace;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("trace must reach a terminal state");
        assert_eq!(trace.status, "completed");
        assert_eq!(trace.route, "local_byok");
        assert!(trace.request_bytes > 0 && trace.response_bytes > 0);
    }

    #[tokio::test]
    async fn http2_byok_run_links_invocation_run_id_and_captures_pipelined_first_chunk() {
        struct CaptureRunIdProvider(mpsc::UnboundedSender<String>);

        impl Provider for CaptureRunIdProvider {
            fn stream(
                &self,
                invocation: ModelInvocation,
                _cancellation: CancellationToken,
            ) -> ProviderStream {
                self.0.send(invocation.run_id).unwrap();
                Box::pin(stream::iter(vec![Ok(ModelEvent::Done(
                    crate::provider::FinishReason::Stop,
                ))]))
            }
        }

        let (run_id_tx, mut run_id_rx) = mpsc::unbounded_channel();
        let (_dir, service, start) = test_service(Arc::new(CaptureRunIdProvider(run_id_tx))).await;
        service.store.set_detailed_logging(true).await.unwrap();
        let request_id = "8e2a1f4c-9b3d-4a7e-8c1f-2d4e6f8a9b0c";

        let start_frame = encode_connect_frame(&start).unwrap();
        let invoke_frame = encode_connect_frame(&invocation_message()).unwrap();
        let finish_frame = encode_connect_frame(&finish_message(false)).unwrap();
        // Pack RunRequest and InvokeModel into the same first HTTP/2 chunk.
        let mut combined = start_frame.to_vec();
        combined.extend_from_slice(&invoke_frame);

        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(4);
        in_tx.send(Ok(Bytes::from(combined))).await.unwrap();

        let mut request = Request::new(ProxyBody::from_stream(ReceiverStream::new(in_rx)));
        request
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static(request_id));
        let response = service.handle(request).await;
        let seen_run_id = receive(&mut run_id_rx).await;
        assert_eq!(seen_run_id, request_id);

        in_tx.send(Ok(finish_frame.clone())).await.unwrap();
        assert_final_frame(body_data_stream(response.into_body()), None).await;

        let trace = tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                if let Some(trace) = service.store.cursor_trace(request_id).await.unwrap() {
                    if trace.status != "running" {
                        return trace;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("trace must reach a terminal state");
        let expected_request_bytes =
            (start_frame.len() + invoke_frame.len() + finish_frame.len()) as i64;
        assert_eq!(trace.request_bytes, expected_request_bytes);
        let request_artifacts: Vec<_> = service
            .store
            .cursor_trace_artifacts(request_id)
            .await
            .unwrap()
            .into_iter()
            .filter(|artifact| artifact.artifact_type == "run_inference_request")
            .collect();
        let captured_bytes: usize = request_artifacts.iter().map(|a| a.data.len()).sum();
        assert_eq!(captured_bytes as i64, expected_request_bytes);
    }

    #[tokio::test]
    async fn buffered_malformed_frame_does_not_wait_for_more_input() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        let mut bytes = encode_connect_frame(&start).unwrap().to_vec();
        bytes.extend_from_slice(&encode_raw_connect_frame(0x80, b""));
        in_tx.send(Ok(Bytes::from(bytes))).await.unwrap();
        let response = service
            .handle(Request::new(ProxyBody::from_stream(ReceiverStream::new(
                in_rx,
            ))))
            .await;
        assert_final_frame(
            body_data_stream(response.into_body()),
            Some("invalid_argument"),
        )
        .await;
    }

    #[tokio::test]
    async fn finish_run_cancels_pending_invocation_and_terminates_response() {
        for aborted in [false, true] {
            let (started_tx, mut started_rx) = mpsc::unbounded_channel();
            let (_dir, service, start) = test_service(Arc::new(PendingProvider(started_tx))).await;
            let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
            in_tx
                .send(Ok(encode_connect_frame(&start).unwrap()))
                .await
                .unwrap();
            in_tx
                .send(Ok(encode_connect_frame(&invocation_message()).unwrap()))
                .await
                .unwrap();
            let response = service
                .handle(Request::new(ProxyBody::from_stream(ReceiverStream::new(
                    in_rx,
                ))))
                .await;
            let cancellation = receive(&mut started_rx).await;
            in_tx
                .send(Ok(encode_connect_frame(&finish_message(aborted)).unwrap()))
                .await
                .unwrap();
            assert_final_frame(body_data_stream(response.into_body()), None).await;
            assert!(cancellation.is_cancelled());
        }
    }

    #[tokio::test]
    async fn cancel_invocation_returns_canceled_error_without_ending_run() {
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (_dir, service, start) = test_service(Arc::new(PendingProvider(started_tx))).await;
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        in_tx
            .send(Ok(encode_connect_frame(&start).unwrap()))
            .await
            .unwrap();
        in_tx
            .send(Ok(encode_connect_frame(&invocation_message()).unwrap()))
            .await
            .unwrap();
        let response = service
            .handle(Request::new(ProxyBody::from_stream(ReceiverStream::new(
                in_rx,
            ))))
            .await;
        let cancellation = receive(&mut started_rx).await;
        in_tx
            .send(Ok(encode_connect_frame(&RunInferenceClientMessage {
                message: Some(ClientMsg::CancelInvocation(RunInferenceCancelInvocation {
                    invocation_id: "pending-invocation".into(),
                })),
                append_seq: 3,
            })
            .unwrap()))
            .await
            .unwrap();
        let mut output = body_data_stream(response.into_body());
        let mut decoder = ConnectFrameDecoder::default();
        loop {
            decoder.push(&next_output(&mut output).await);
            let (flags, payload) = decoder.next_frame().unwrap().unwrap();
            assert_eq!(flags, 0);
            let message = RunInferenceServerMessage::decode(payload).unwrap();
            if let Some(ServerMsg::InvocationEnd(end)) = message.message {
                assert_eq!(end.invocation_id, "pending-invocation");
                assert_eq!(
                    end.error
                        .expect("cancellation must not signal success")
                        .code,
                    1
                );
                break;
            }
        }
        assert!(cancellation.is_cancelled());
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(false)).unwrap()))
            .await
            .unwrap();
        assert_final_frame(output, None).await;
    }

    #[tokio::test]
    async fn byok_run_emits_ready_without_delta_streams_response_and_finishes() {
        let (msg_tx, msg_rx) = mpsc::channel(32);
        let (tx, mut rx) = mpsc::channel(32);
        let writer = tokio::spawn(run_server_writer(msg_rx, tx, None));
        let run_request = RunInferenceRunRequest {
            conversation_id: "conv-1".into(),
            requested_model: Some(InferenceRequestedModel {
                model_id: "byok-1".into(),
                max_mode: false,
                parameters: vec![],
                built_in_model: false,
            }),
            ..Default::default()
        };
        let invoke = encode_connect_frame(&RunInferenceClientMessage {
            message: Some(ClientMsg::InvokeModel(RunInferenceInvokeModel {
                invocation_id: "inv-1".into(),
                request: Some(InferenceStreamRequest {
                    messages: vec![InferenceCoreMessage {
                        role: InferenceMessageRole::User as i32,
                        content: Some(
                            crate::cursor::inference::codec::inference_core_message::Content::Text(
                                "ping".into(),
                            ),
                        ),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                purpose: 0,
            })),
            append_seq: 2,
        })
        .unwrap();
        let finish = encode_connect_frame(&RunInferenceClientMessage {
            message: Some(ClientMsg::FinishRun(RunInferenceFinishRun {
                aborted: false,
                turn_completed: Some(true),
            })),
            append_seq: 3,
        })
        .unwrap();

        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        let session = tokio::spawn(run_byok_session(
            Arc::new(MockProvider),
            test_model(),
            run_request,
            1,
            ProxyBody::from_stream(ReceiverStream::new(in_rx)),
            ConnectFrameDecoder::default(),
            msg_tx,
            None,
            Duration::from_millis(1),
        ));

        let mut decoder = ConnectFrameDecoder::default();
        let mut got_ready = false;
        let mut got_invocation_id = false;
        let mut got_text = false;
        let mut got_end = false;
        let mut got_end_stream = false;
        let mut last_seq = 0;
        in_tx.send(Ok(invoke)).await.unwrap();
        while let Some(chunk) = rx.recv().await {
            decoder.push(&chunk.unwrap());
            while let Some((flags, body)) = decoder.next_frame().unwrap() {
                if (flags & crate::cursor::inference::codec::END_STREAM_FLAG) != 0 {
                    got_end_stream = true;
                    continue;
                }
                let msg = RunInferenceServerMessage::decode(body).unwrap();
                assert!(msg.seq > last_seq, "seq must be strictly monotonic");
                last_seq = msg.seq;
                match msg.message {
                    Some(ServerMsg::RunReady(ready)) => {
                        assert!(ready.supports_self_summary);
                        assert!(ready.accepts_agent_events);
                        assert!(!ready.accepts_delta_invocations);
                        assert!(!ready.accepts_delta_base_seeds);
                        assert!(ready.accepts_client_heartbeat);
                        let meta = ready.prompt_model_metadata.expect("prompt metadata");
                        assert_eq!(meta.vendor, "openai");
                        assert_eq!(meta.prompt_version, "latest");
                        got_ready = true;
                    }
                    Some(ServerMsg::InvocationResponse(resp)) => {
                        match resp.response.and_then(|r| r.response) {
                            Some(crate::cursor::inference::codec::inference_stream_response::Response::InvocationId(info)) => {
                                assert_eq!(info.invocation_id, "inv-1");
                                got_invocation_id = true;
                            }
                            Some(crate::cursor::inference::codec::inference_stream_response::Response::TextPart(part)) if part.text == "hello" => {
                                got_text = true;
                            }
                            _ => {}
                        }
                    }
                    Some(ServerMsg::InvocationEnd(end)) => {
                        assert_eq!(end.invocation_id, "inv-1");
                        assert!(end.error.is_none());
                        got_end = true;
                        in_tx.send(Ok(finish.clone())).await.unwrap();
                    }
                    _ => {}
                }
            }
        }
        session.await.unwrap();
        writer.await.unwrap();
        assert!(got_ready && got_invocation_id && got_text && got_end && got_end_stream);
    }

    async fn test_service(
        provider: Arc<dyn Provider>,
    ) -> (
        tempfile::TempDir,
        RunInferenceService,
        RunInferenceClientMessage,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            dir.path().join("sse-bridge.db").display()
        ))
        .await
        .unwrap();
        let model = test_model();
        let saved = store
            .create_model(&crate::model::ModelConfigInput {
                sort_order: 0,
                display_name: model.display_name.clone(),
                group_name: None,
                model_type: model.model_type,
                base_url: model.base_url.clone(),
                use_full_url: false,
                api_key: model.api_key.clone(),
                tooltip_data: "test tooltip".into(),
                model_id: model.model_id.clone(),
                reasoning_effort: None,
                openai_endpoint: model.openai_endpoint.clone(),
                openai_extra_params_enabled: false,
                openai_extra_params: serde_json::json!({}),
                custom_headers_enabled: false,
                custom_headers: serde_json::json!({}),
                anthropic_extra_params_enabled: false,
                anthropic_extra_params: serde_json::json!({}),
                context_window_tokens: model.context_window_tokens,
                max_completion_tokens: model.max_completion_tokens,
                anthropic_max_tokens: None,
                anthropic_thinking_effort: None,
                thinking_budget_tokens: None,
            })
            .await
            .unwrap();
        let clients = NetworkClients::new(store.clone());
        let service = RunInferenceService::new(store, provider, clients);

        let start = RunInferenceClientMessage {
            message: Some(ClientMsg::RunRequest(RunInferenceRunRequest {
                conversation_id: "conv-sse".into(),
                requested_model: Some(InferenceRequestedModel {
                    model_id: saved.model_hash,
                    max_mode: false,
                    parameters: vec![],
                    built_in_model: false,
                }),
                agent_mode: Some("agent".into()),
                ..Default::default()
            })),
            append_seq: 1,
        };
        (dir, service, start)
    }

    #[tokio::test]
    async fn sse_bridge_routes_run_inference_bidi_append_and_streams_ready() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let start_payload = start.encode_to_vec();

        // Must fail AgentClientMessage decode just like Cursor's real http1_sse BidiAppend.
        assert!(matches!(
            service
                .try_start_bidi_append("req-sse", &start_payload)
                .await,
            BidiAppendRoute::Handled
        ));

        let SseRoute::Byok(response) = service.take_sse_route("req-sse").await else {
            panic!("expected BYOK SSE route");
        };
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("x-cursor-agent-transport-mode")
                .and_then(|v| v.to_str().ok()),
            Some("http1_sse")
        );

        let finish_payload = RunInferenceClientMessage {
            message: Some(ClientMsg::FinishRun(RunInferenceFinishRun {
                aborted: false,
                turn_completed: Some(true),
            })),
            append_seq: 2,
        }
        .encode_to_vec();
        assert!(matches!(
            service
                .try_route_existing_bidi_append("req-sse", &finish_payload)
                .await,
            Some(BidiAppendRoute::Handled)
        ));

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let mut decoder = ConnectFrameDecoder::default();
        decoder.push(&body);
        let (flags, payload) = decoder.next_frame().unwrap().expect("RunReady frame");
        assert_eq!(flags, 0);
        let msg = RunInferenceServerMessage::decode(payload).unwrap();
        assert!(matches!(msg.message, Some(ServerMsg::RunReady(_))));
    }

    #[tokio::test]
    async fn sse_timeout_passthrough_keeps_late_bidi_append_on_official_upstream() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let SseRoute::Official(official) = service.take_sse_route("req-late").await else {
            panic!("timed-out SSE must claim the official route");
        };
        // An old timer cannot evict a live stream.
        expire_official(
            &service.sse_sessions,
            "req-late",
            &official.trace,
            OfficialPhase::Waiting,
        );
        assert!(matches!(
            service.take_sse_route("req-late").await,
            SseRoute::Conflict
        ));
        assert!(matches!(
            service
                .try_start_bidi_append("req-late", &start.encode_to_vec())
                .await,
            BidiAppendRoute::ForwardUpstream
        ));
        drop(official);
        assert!(matches!(
            service
                .try_start_bidi_append("req-late", &start.encode_to_vec())
                .await,
            BidiAppendRoute::ForwardUpstream
        ));
    }

    #[tokio::test]
    async fn first_append_after_official_close_stays_official_until_expiry() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let id = "late-first";
        let SseRoute::Official(official) = service.take_sse_route(id).await else {
            panic!("expected an official SSE timeout");
        };
        let trace = official.trace.clone();
        drop(official);
        let payload = start.encode_to_vec();
        assert!(matches!(
            service.try_start_bidi_append(id, &payload).await,
            BidiAppendRoute::ForwardUpstream
        ));
        expire_official(&service.sse_sessions, id, &trace, OfficialPhase::Closed);
        assert!(matches!(
            service.try_start_bidi_append(id, &payload).await,
            BidiAppendRoute::Handled
        ));
        expire_official(&service.sse_sessions, id, &trace, OfficialPhase::Closed);
        assert!(matches!(
            service.take_sse_route(id).await,
            SseRoute::Byok(_)
        ));
    }

    #[tokio::test]
    async fn sse_route_timeout_wins_over_a_model_lookup_waiting_for_the_pool() {
        check_blocked_lookup(false).await;
    }

    #[tokio::test]
    async fn closed_official_sse_cannot_be_reopened_by_a_stale_lookup() {
        check_blocked_lookup(true).await;
    }

    async fn blocked_lookup(
        service: &RunInferenceService,
        start: &RunInferenceClientMessage,
        request_id: &'static str,
    ) -> (
        Vec<sqlx::pool::PoolConnection<sqlx::Sqlite>>,
        tokio::task::JoinHandle<BidiAppendRoute>,
    ) {
        let mut held_connections = Vec::new();
        for _ in 0..4 {
            held_connections.push(service.store.pool().acquire().await.unwrap());
        }

        let payload = start.encode_to_vec();
        let lookup = {
            let service = (*service).clone();
            tokio::spawn(async move { service.try_start_bidi_append(request_id, &payload).await })
        };
        tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                if matches!(
                    service.sse_sessions.lock().unwrap().get(request_id),
                    Some(SseSession::Pending { .. })
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("model lookup did not publish a pending route");
        (held_connections, lookup)
    }

    async fn check_blocked_lookup(close_first: bool) {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let request_id = "req-db-wait";
        let (held_connections, lookup) = blocked_lookup(&service, &start, request_id).await;

        let SseRoute::Official(official) = service.take_sse_route(request_id).await else {
            panic!("the SSE timeout must claim the official route");
        };
        let mut official = Some(official);
        if close_first {
            drop(official.take());
        }
        drop(held_connections);
        assert!(matches!(
            lookup.await.unwrap(),
            BidiAppendRoute::ForwardUpstream
        ));
        drop(official);
        assert!(matches!(
            service.sse_sessions.lock().unwrap().get(request_id),
            Some(SseSession::Upstream {
                phase: OfficialPhase::Closed,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn pending_lookup_followup_keeps_both_bidi_appends_on_byok_route() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let request_id = "req-followup-during-lookup";
        let (held_connections, lookup) = blocked_lookup(&service, &start, request_id).await;

        let followup_payload = invocation_message().encode_to_vec();
        let followup = service.try_route_existing_bidi_append(request_id, &followup_payload);
        tokio::pin!(followup);
        assert!(futures_util::poll!(&mut followup).is_pending());
        drop(held_connections);
        assert!(matches!(lookup.await.unwrap(), BidiAppendRoute::Handled));
        assert!(matches!(
            tokio::time::timeout(TEST_TIMEOUT, followup).await.unwrap(),
            Some(BidiAppendRoute::Handled)
        ));
        let SseRoute::Byok(response) = service.take_sse_route(request_id).await else {
            panic!("the pending followup must claim the BYOK route");
        };
        drop(response);
    }

    #[tokio::test]
    async fn official_timeout_wakes_pending_followup_and_keeps_it_official() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let request_id = "req-official-timeout-followup";
        let (held_connections, lookup) = blocked_lookup(&service, &start, request_id).await;

        let followup_payload = invocation_message().encode_to_vec();
        let followup = service.try_route_existing_bidi_append(request_id, &followup_payload);
        tokio::pin!(followup);
        assert!(futures_util::poll!(&mut followup).is_pending());
        let official =
            tokio::time::timeout(Duration::from_secs(3), service.take_sse_route(request_id))
                .await
                .expect("SSE timeout did not claim official route");
        assert!(matches!(&official, SseRoute::Official(_)));
        assert!(matches!(
            tokio::time::timeout(TEST_TIMEOUT, followup).await.unwrap(),
            Some(BidiAppendRoute::ForwardUpstream)
        ));
        drop(held_connections);
        assert!(matches!(
            lookup.await.unwrap(),
            BidiAppendRoute::ForwardUpstream
        ));
        drop(official);
    }

    #[tokio::test]
    async fn cancelled_pending_lookup_releases_request_id_for_retry() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let request_id = "req-cancelled-lookup";
        let (held_connections, lookup) = blocked_lookup(&service, &start, request_id).await;

        lookup.abort();
        let _ = lookup.await;
        assert!(!service
            .sse_sessions
            .lock()
            .unwrap()
            .contains_key(request_id));
        drop(held_connections);

        assert!(matches!(
            service
                .try_start_bidi_append(request_id, &start.encode_to_vec())
                .await,
            BidiAppendRoute::Handled
        ));
        let SseRoute::Byok(response) = service.take_sse_route(request_id).await else {
            panic!("retry must claim the BYOK route");
        };
        drop(response);
    }

    #[tokio::test]
    async fn duplicate_sse_cannot_hijack_an_active_byok_bidi_route() {
        let (_dir, service, start) = test_service(Arc::new(MockProvider)).await;
        let request_id = "req-duplicate-sse";
        assert!(matches!(
            service
                .try_start_bidi_append(request_id, &start.encode_to_vec())
                .await,
            BidiAppendRoute::Handled
        ));
        let SseRoute::Byok(response) = service.take_sse_route(request_id).await else {
            panic!("expected the first SSE request to claim BYOK");
        };
        assert!(matches!(
            service.take_sse_route(request_id).await,
            SseRoute::Conflict
        ));
        assert!(matches!(
            service
                .try_route_existing_bidi_append(request_id, &finish_message(false).encode_to_vec())
                .await,
            Some(BidiAppendRoute::Handled)
        ));
        drop(response);
    }

    async fn wait_for_trace(
        store: &Store,
        request_id: &str,
    ) -> crate::model::CursorRunTraceSummary {
        tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                if let Some(trace) = store.cursor_trace(request_id).await.unwrap() {
                    if trace.status != "running" {
                        return trace;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("trace must reach a terminal state")
    }

    #[tokio::test]
    async fn official_sse_route_traces_requests_responses_and_cleans_up_session() {
        let (_dir, service, _) = test_service(Arc::new(MockProvider)).await;
        service.store.set_detailed_logging(true).await.unwrap();
        let request_id = "2b7e1516-28ae-42a6-abf7-158809cf4f3c";
        let official_start = RunInferenceClientMessage {
            message: Some(ClientMsg::RunRequest(RunInferenceRunRequest {
                conversation_id: "conv-official".into(),
                requested_model: Some(InferenceRequestedModel {
                    model_id: "claude-4-sonnet".into(),
                    max_mode: false,
                    parameters: vec![],
                    built_in_model: true,
                }),
                ..Default::default()
            })),
            append_seq: 1,
        }
        .encode_to_vec();
        let finish_payload = finish_message(false).encode_to_vec();

        assert!(matches!(
            service
                .try_start_bidi_append(request_id, &official_start)
                .await,
            BidiAppendRoute::ForwardUpstream
        ));
        let SseRoute::Official(official) = service.take_sse_route(request_id).await else {
            panic!("expected official SSE route");
        };
        assert!(matches!(
            service
                .try_route_existing_bidi_append(request_id, &finish_payload)
                .await,
            Some(BidiAppendRoute::ForwardUpstream)
        ));

        let upstream = axum::response::Response::builder()
            .status(axum::http::StatusCode::OK)
            .body(axum::body::Body::from_stream(stream::iter([
                Ok::<_, std::io::Error>(Bytes::from_static(b"chunk-1")),
                Ok(Bytes::from_static(b"chunk-2")),
            ])))
            .unwrap();
        let route_trace = official.trace.clone();
        let wrapped = official.wrap_response(upstream);
        let body = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], b"chunk-1chunk-2");

        assert!(matches!(
            service.sse_sessions.lock().unwrap().get(request_id),
            Some(SseSession::Upstream {
                phase: OfficialPhase::Closed,
                ..
            })
        ));
        assert!(matches!(
            service
                .try_route_existing_bidi_append(request_id, &finish_payload)
                .await,
            Some(BidiAppendRoute::ForwardUpstream)
        ));
        expire_official(
            &service.sse_sessions,
            request_id,
            &route_trace,
            OfficialPhase::Waiting,
        );
        assert!(service
            .sse_sessions
            .lock()
            .unwrap()
            .contains_key(request_id));
        expire_official(
            &service.sse_sessions,
            request_id,
            &route_trace,
            OfficialPhase::Closed,
        );
        assert!(!service
            .sse_sessions
            .lock()
            .unwrap()
            .contains_key(request_id));
        let trace = wait_for_trace(&service.store, request_id).await;
        assert_eq!(trace.route, "cursor_official");
        assert_eq!(trace.status, "completed");
        assert_eq!(trace.model_id.as_deref(), Some("claude-4-sonnet"));
        assert_eq!(trace.http_status, Some(200));
        assert_eq!(
            trace.request_bytes,
            (official_start.len() + 5 + finish_payload.len() + 5) as i64
        );
        assert_eq!(trace.response_bytes, 14);
        assert_eq!(trace.response_event_count, 2);
        let artifacts = service
            .store
            .cursor_trace_artifacts(request_id)
            .await
            .unwrap();
        assert_eq!(artifacts.len(), 4);
        assert_eq!(artifacts[2].source, "cursor_official");
    }

    #[tokio::test]
    async fn traced_upstream_stream_records_http_error_stream_error_and_early_drop() {
        let (_dir, service, _) = test_service(Arc::new(MockProvider)).await;

        // Non-2xx HTTP response completes with error status.
        let id = "11111111-1111-4111-8111-111111111111";
        let trace = service.start_trace(Some(id), Some("conv"), "cursor_official", Some("gpt-5"));
        trace.response_started(502);
        let mut s = TracedUpstreamStream {
            inner: Box::pin(stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
                b"bad gateway",
            ))])),
            status: StatusCode::BAD_GATEWAY,
            trace: Some(trace),
            _cleanup: None,
        };
        while s.next().await.is_some() {}
        let summary = wait_for_trace(&service.store, id).await;
        assert_eq!(summary.status, "error");
        assert_eq!(summary.http_status, Some(502));
        assert_eq!(summary.error_message.as_deref(), Some("upstream HTTP 502"));

        // Early drop cancels immediately even when another recorder clone (outgoing pump) exists.
        let id = "22222222-2222-4222-8222-222222222222";
        let trace = service.start_trace(Some(id), Some("conv"), "cursor_official", Some("gpt-5"));
        let outgoing_clone = trace.clone();
        trace.response_started(200);
        let s = TracedUpstreamStream {
            inner: Box::pin(stream::pending::<Result<Bytes, std::io::Error>>()),
            status: StatusCode::OK,
            trace: Some(trace),
            _cleanup: None,
        };
        drop(s);
        let summary = wait_for_trace(&service.store, id).await;
        assert_eq!(summary.status, "cancelled");
        drop(outgoing_clone);

        // Stream transport error closes trace as error.
        let id = "33333333-3333-4333-8333-333333333333";
        let trace = service.start_trace(Some(id), Some("conv"), "cursor_official", Some("gpt-5"));
        trace.response_started(200);
        let mut s = TracedUpstreamStream {
            inner: Box::pin(stream::iter([Err::<Bytes, _>(std::io::Error::other(
                "stream reset",
            ))])),
            status: StatusCode::OK,
            trace: Some(trace),
            _cleanup: None,
        };
        assert!(s.next().await.unwrap().is_err());
        let summary = wait_for_trace(&service.store, id).await;
        assert_eq!(summary.status, "error");
        assert_eq!(summary.error_message.as_deref(), Some("stream reset"));
    }

    #[tokio::test]
    async fn retries_transient_pre_output_errors_with_unique_call_ids_and_completes_trace() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        struct FlakyProvider {
            attempts: AtomicUsize,
            seen_call_ids: Mutex<Vec<String>>,
        }

        impl Provider for FlakyProvider {
            fn stream(
                &self,
                invocation: ModelInvocation,
                _cancellation: CancellationToken,
            ) -> ProviderStream {
                self.seen_call_ids.lock().unwrap().push(invocation.call_id);
                match self.attempts.fetch_add(1, AtomicOrdering::SeqCst) {
                    0 => Box::pin(stream::iter(vec![Err(crate::Error::ProviderResponse {
                        message: "OpenAI Responses 429 Too Many Requests".into(),
                        kind: crate::error::ProviderErrorKind::RateLimit,
                        retryable: true,
                        retry_after: None,
                    })])),
                    1 => Box::pin(stream::iter(vec![
                        Ok(ModelEvent::Start {
                            model_call_id: "m-2".into(),
                        }),
                        Ok(ModelEvent::ThinkingStart),
                        Err(crate::Error::ProviderResponse {
                            message: "OpenAI Responses error: upstream_stream_read_error".into(),
                            kind: crate::error::ProviderErrorKind::Transient,
                            retryable: true,
                            retry_after: None,
                        }),
                    ])),
                    _ => Box::pin(stream::iter(vec![
                        Ok(ModelEvent::TextDelta("recovered".into())),
                        Ok(ModelEvent::Done(crate::provider::FinishReason::Stop)),
                    ])),
                }
            }
        }

        let provider = Arc::new(FlakyProvider {
            attempts: AtomicUsize::new(0),
            seen_call_ids: Mutex::new(Vec::new()),
        });
        let (_dir, service, start) = test_service(provider.clone()).await;
        let service = service.with_retry_base_delay(Duration::from_millis(1));
        let request_id = "44444444-4444-4444-8444-444444444444";

        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        in_tx
            .send(Ok(encode_connect_frame(&start).unwrap()))
            .await
            .unwrap();
        in_tx
            .send(Ok(encode_connect_frame(&invocation_message()).unwrap()))
            .await
            .unwrap();
        let mut request = Request::new(ProxyBody::from_stream(ReceiverStream::new(in_rx)));
        request
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static(request_id));
        let response = service.handle(request).await;
        let mut output = body_data_stream(response.into_body());
        let mut decoder = ConnectFrameDecoder::default();
        let mut saw_text = false;
        let mut saw_clean_end = false;
        while !saw_clean_end {
            decoder.push(&next_output(&mut output).await);
            while let Some((flags, payload)) = decoder.next_frame().unwrap() {
                assert_eq!(flags, 0);
                let msg = RunInferenceServerMessage::decode(payload).unwrap();
                match msg.message {
                    Some(ServerMsg::InvocationResponse(resp)) => {
                        if let Some(crate::cursor::inference::codec::inference_stream_response::Response::TextPart(p)) =
                            resp.response.and_then(|r| r.response)
                        {
                            if p.text == "recovered" {
                                saw_text = true;
                            }
                        }
                    }
                    Some(ServerMsg::InvocationEnd(end)) => {
                        assert!(end.error.is_none(), "retry should succeed cleanly: {:?}", end.error);
                        saw_clean_end = true;
                    }
                    _ => {}
                }
            }
        }
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(false)).unwrap()))
            .await
            .unwrap();
        assert_final_frame(output, None).await;
        assert!(saw_text);
        assert_eq!(
            *provider.seen_call_ids.lock().unwrap(),
            vec![
                "pending-invocation",
                "pending-invocation#retry-1",
                "pending-invocation#retry-2"
            ]
        );
        let trace = wait_for_trace(&service.store, request_id).await;
        assert_eq!(trace.status, "completed");
        assert!(trace.error_message.is_none());
    }

    #[tokio::test]
    async fn exhausted_or_post_output_provider_errors_mark_trace_as_error_with_typed_codes() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        // Case 1: Always-503 exhausts 1 + 3 retries, emits Overloaded / Connect 14, and marks trace "error".
        struct Always503Provider(AtomicUsize);
        impl Provider for Always503Provider {
            fn stream(&self, _: ModelInvocation, _: CancellationToken) -> ProviderStream {
                self.0.fetch_add(1, AtomicOrdering::SeqCst);
                Box::pin(stream::iter(vec![Err(crate::Error::ProviderResponse {
                    message: "OpenAI Responses 503 Service Unavailable".into(),
                    kind: crate::error::ProviderErrorKind::Overloaded,
                    retryable: true,
                    retry_after: None,
                })]))
            }
        }

        let provider = Arc::new(Always503Provider(AtomicUsize::new(0)));
        let (_dir, service, start) = test_service(provider.clone()).await;
        let service = service.with_retry_base_delay(Duration::from_millis(1));
        let request_id = "55555555-5555-4555-8555-555555555555";

        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        in_tx
            .send(Ok(encode_connect_frame(&start).unwrap()))
            .await
            .unwrap();
        in_tx
            .send(Ok(encode_connect_frame(&invocation_message()).unwrap()))
            .await
            .unwrap();
        let mut request = Request::new(ProxyBody::from_stream(ReceiverStream::new(in_rx)));
        request
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static(request_id));
        let response = service.handle(request).await;
        let mut output = body_data_stream(response.into_body());
        let mut decoder = ConnectFrameDecoder::default();
        let mut saw_overloaded = false;
        let mut end_code = None;
        while end_code.is_none() {
            decoder.push(&next_output(&mut output).await);
            while let Some((flags, payload)) = decoder.next_frame().unwrap() {
                assert_eq!(flags, 0);
                let msg = RunInferenceServerMessage::decode(payload).unwrap();
                match msg.message {
                    Some(ServerMsg::InvocationResponse(resp)) => {
                        if let Some(crate::cursor::inference::codec::inference_stream_response::Response::Error(err)) =
                            resp.response.and_then(|r| r.response)
                        {
                            assert_eq!(
                                err.error_type,
                                crate::cursor::inference::codec::InferenceStreamErrorType::Overloaded as i32
                            );
                            saw_overloaded = true;
                        }
                    }
                    Some(ServerMsg::InvocationEnd(end)) => {
                        end_code = Some(end.error.expect("expected invocation error").code);
                    }
                    _ => {}
                }
            }
        }
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(false)).unwrap()))
            .await
            .unwrap();
        assert_final_frame(output, None).await;
        assert!(saw_overloaded);
        assert_eq!(end_code, Some(14));
        assert_eq!(
            provider.0.load(AtomicOrdering::SeqCst),
            (MAX_INVOCATION_RETRIES + 1) as usize
        );
        let trace = wait_for_trace(&service.store, request_id).await;
        assert_eq!(trace.status, "error");
        assert!(
            trace
                .error_message
                .as_deref()
                .is_some_and(|m| m.contains("503 Service Unavailable")),
            "unexpected trace error: {:?}",
            trace.error_message
        );

        // Case 2: Error after partial visible output must NOT retry, and must still mark trace "error".
        struct MidStreamErrorProvider(AtomicUsize);
        impl Provider for MidStreamErrorProvider {
            fn stream(&self, _: ModelInvocation, _: CancellationToken) -> ProviderStream {
                self.0.fetch_add(1, AtomicOrdering::SeqCst);
                Box::pin(stream::iter(vec![
                    Ok(ModelEvent::TextDelta("partial".into())),
                    Err(crate::Error::transient_provider("stream dropped mid-text")),
                ]))
            }
        }

        let mid_provider = Arc::new(MidStreamErrorProvider(AtomicUsize::new(0)));
        let (_dir2, service2, start2) = test_service(mid_provider.clone()).await;
        let service2 = service2.with_retry_base_delay(Duration::from_millis(1));
        let request_id2 = "66666666-6666-4666-8666-666666666666";

        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        in_tx
            .send(Ok(encode_connect_frame(&start2).unwrap()))
            .await
            .unwrap();
        in_tx
            .send(Ok(encode_connect_frame(&invocation_message()).unwrap()))
            .await
            .unwrap();
        let mut request = Request::new(ProxyBody::from_stream(ReceiverStream::new(in_rx)));
        request
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static(request_id2));
        let response = service2.handle(request).await;
        let mut output = body_data_stream(response.into_body());
        let mut decoder = ConnectFrameDecoder::default();
        let mut end_code2 = None;
        while end_code2.is_none() {
            decoder.push(&next_output(&mut output).await);
            while let Some((flags, payload)) = decoder.next_frame().unwrap() {
                assert_eq!(flags, 0);
                let msg = RunInferenceServerMessage::decode(payload).unwrap();
                if let Some(ServerMsg::InvocationEnd(end)) = msg.message {
                    end_code2 = Some(end.error.expect("expected invocation error").code);
                }
            }
        }
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(true)).unwrap()))
            .await
            .unwrap();
        assert_final_frame(output, None).await;
        assert_eq!(mid_provider.0.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(end_code2, Some(14));
        let trace2 = wait_for_trace(&service2.store, request_id2).await;
        assert_eq!(trace2.status, "error");
        assert!(trace2
            .error_message
            .as_deref()
            .is_some_and(|m| m.contains("stream dropped mid-text")));
    }

    #[tokio::test]
    async fn run_ready_uses_default_context_window_when_model_limit_is_unset() {
        let mut model = test_model();
        model.context_window_tokens = None;
        assert_ready_metadata(
            model,
            vec![],
            crate::cursor::inference::translate::DEFAULT_CONTEXT_WINDOW_TOKENS,
            None,
        )
        .await;
    }

    #[tokio::test]
    async fn run_ready_omits_effort_level_and_reports_context_window() {
        let mut model = test_model();
        model.model_type = ModelType::Anthropic;
        model.anthropic_thinking_effort = Some("xhigh".into());
        assert_ready_metadata(model.clone(), vec![], 128_000, None).await;
        assert_ready_metadata(
            model,
            vec![("context", "1m"), ("reasoning", "low")],
            1_000_000,
            None,
        )
        .await;
    }

    async fn assert_ready_metadata(
        model: ModelConfig,
        params: Vec<(&str, &str)>,
        expected_limit: i32,
        expected_effort: Option<&str>,
    ) {
        let requested_model = InferenceRequestedModel {
            model_id: model.model_hash.clone(),
            parameters: params
                .into_iter()
                .map(
                    |(id, value)| crate::cursor::inference::codec::InferenceModelParameterValue {
                        id: id.into(),
                        value: value.into(),
                    },
                )
                .collect(),
            ..Default::default()
        };

        let (msg_tx, msg_rx) = mpsc::channel(16);
        let (tx, mut rx) = mpsc::channel(16);
        let writer = tokio::spawn(run_server_writer(msg_rx, tx, None));
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(4);
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(false)).unwrap()))
            .await
            .unwrap();
        let session = tokio::spawn(run_byok_session(
            Arc::new(MockProvider),
            model,
            RunInferenceRunRequest {
                conversation_id: "conv-default-ctx".into(),
                requested_model: Some(requested_model),
                ..Default::default()
            },
            1,
            ProxyBody::from_stream(ReceiverStream::new(in_rx)),
            ConnectFrameDecoder::default(),
            msg_tx,
            None,
            Duration::from_millis(1),
        ));

        let mut decoder = ConnectFrameDecoder::default();
        let mut metadata = None;
        while let Some(chunk) = rx.recv().await {
            decoder.push(&chunk.unwrap());
            while let Some((flags, body)) = decoder.next_frame().unwrap() {
                if (flags & END_STREAM_FLAG) != 0 {
                    continue;
                }
                let msg = RunInferenceServerMessage::decode(body).unwrap();
                if let Some(ServerMsg::RunReady(ready)) = msg.message {
                    metadata = ready.prompt_model_metadata;
                }
            }
        }
        session.await.unwrap();
        writer.await.unwrap();
        let metadata = metadata.expect("missing RunReady prompt model metadata");
        assert_eq!(metadata.agent_token_limit, Some(expected_limit));
        assert_eq!(metadata.effort_level.as_deref(), expected_effort);
    }

    #[tokio::test]
    async fn token_limit_error_omits_invocation_end_error_so_client_preserves_input_limit() {
        struct InputLimitProvider;
        impl Provider for InputLimitProvider {
            fn stream(&self, _: ModelInvocation, _: CancellationToken) -> ProviderStream {
                Box::pin(stream::iter(vec![Err(crate::Error::ProviderResponse {
                    message: "context_length_exceeded".into(),
                    kind: crate::error::ProviderErrorKind::InputTokenLimit,
                    retryable: false,
                    retry_after: None,
                })]))
            }
        }

        let (_dir, service, start) = test_service(Arc::new(InputLimitProvider)).await;
        let request_id = "77777777-7777-4777-8777-777777777777";
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        in_tx
            .send(Ok(encode_connect_frame(&start).unwrap()))
            .await
            .unwrap();
        in_tx
            .send(Ok(encode_connect_frame(&invocation_message()).unwrap()))
            .await
            .unwrap();
        let mut request = Request::new(ProxyBody::from_stream(ReceiverStream::new(in_rx)));
        request
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static(request_id));
        let response = service.handle(request).await;
        let mut output = body_data_stream(response.into_body());
        let mut decoder = ConnectFrameDecoder::default();
        let mut saw_input_limit_stream_err = false;
        let mut saw_end = false;
        while !saw_end {
            decoder.push(&next_output(&mut output).await);
            while let Some((flags, payload)) = decoder.next_frame().unwrap() {
                assert_eq!(flags, 0);
                let msg = RunInferenceServerMessage::decode(payload).unwrap();
                match msg.message {
                    Some(ServerMsg::InvocationResponse(resp)) => {
                        if let Some(
                            crate::cursor::inference::codec::inference_stream_response::Response::Error(
                                err,
                            ),
                        ) = resp.response.and_then(|r| r.response)
                        {
                            assert!(err.is_input_token_limit_error);
                            assert_eq!(
                                err.error_type,
                                crate::cursor::inference::codec::InferenceStreamErrorType::InputTokenLimit
                                    as i32
                            );
                            saw_input_limit_stream_err = true;
                        }
                    }
                    Some(ServerMsg::InvocationEnd(end)) => {
                        assert!(
                            end.error.is_none(),
                            "InvocationEnd.error would overwrite InputTokenLimitError in Cursor"
                        );
                        saw_end = true;
                    }
                    _ => {}
                }
            }
        }
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(false)).unwrap()))
            .await
            .unwrap();
        assert_final_frame(output, None).await;
        assert!(saw_input_limit_stream_err);
        let trace = wait_for_trace(&service.store, request_id).await;
        assert_eq!(trace.status, "error");
        assert!(trace
            .error_message
            .as_deref()
            .is_some_and(|m| m.contains("context_length_exceeded")));
    }

    #[tokio::test]
    async fn unused_prewarm_stream_writes_no_trace_row() {
        let (_dir, service, mut start) = test_service(Arc::new(MockProvider)).await;
        if let Some(ClientMsg::RunRequest(req)) = start.message.as_mut() {
            req.prewarm = true;
        }
        let request_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(4);
        in_tx
            .send(Ok(encode_connect_frame(&start).unwrap()))
            .await
            .unwrap();
        let mut request = Request::new(ProxyBody::from_stream(ReceiverStream::new(in_rx)));
        request
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static(request_id));
        let response = service.handle(request).await;
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(true)).unwrap()))
            .await
            .unwrap();
        assert_final_frame(body_data_stream(response.into_body()), None).await;
        // Give any accidental background task a brief chance to write.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(service
            .store
            .cursor_trace(request_id)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn adopted_prewarm_stream_creates_trace_on_first_invocation_with_full_bytes() {
        let (_dir, service, mut start) = test_service(Arc::new(MockProvider)).await;
        service.store.set_detailed_logging(true).await.unwrap();
        if let Some(ClientMsg::RunRequest(req)) = start.message.as_mut() {
            req.prewarm = true;
        }
        let request_id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
        let start_frame = encode_connect_frame(&start).unwrap();
        let invoke_frame = encode_connect_frame(&invocation_message()).unwrap();
        let finish_frame = encode_connect_frame(&finish_message(false)).unwrap();
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        in_tx.send(Ok(start_frame.clone())).await.unwrap();
        let mut request = Request::new(ProxyBody::from_stream(ReceiverStream::new(in_rx)));
        request
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static(request_id));
        let response = service.handle(request).await;

        // Before InvokeModel, no trace row should exist yet.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(service
            .store
            .cursor_trace(request_id)
            .await
            .unwrap()
            .is_none());

        in_tx.send(Ok(invoke_frame.clone())).await.unwrap();
        let mut output = body_data_stream(response.into_body());
        let mut decoder = ConnectFrameDecoder::default();
        let mut saw_end = false;
        while !saw_end {
            decoder.push(&next_output(&mut output).await);
            while let Some((flags, payload)) = decoder.next_frame().unwrap() {
                assert_eq!(flags, 0);
                let msg = RunInferenceServerMessage::decode(payload).unwrap();
                if matches!(msg.message, Some(ServerMsg::InvocationEnd(_))) {
                    saw_end = true;
                }
            }
        }
        in_tx.send(Ok(finish_frame.clone())).await.unwrap();
        assert_final_frame(output, None).await;

        let trace = wait_for_trace(&service.store, request_id).await;
        assert_eq!(trace.status, "completed");
        assert_eq!(trace.http_status, Some(200));
        assert_eq!(
            trace.request_bytes,
            (start_frame.len() + invoke_frame.len() + finish_frame.len()) as i64
        );
        assert!(trace.response_bytes > 0);
        assert!(trace.response_event_count >= 2);
        assert!(trace.first_response_at_ms.unwrap() >= trace.received_at_ms);
    }

    #[tokio::test]
    async fn run_ready_advertises_accepts_agent_events_and_ignores_agent_event_frames() {
        let (msg_tx, msg_rx) = mpsc::channel(16);
        let (tx, mut rx) = mpsc::channel(16);
        let writer = tokio::spawn(run_server_writer(msg_rx, tx, None));
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        let agent_event = RunInferenceClientMessage {
            append_seq: 2,
            message: Some(ClientMsg::AgentEvent(
                crate::cursor::inference::codec::RunInferenceAgentEvent {
                    method_name: "telemetry".into(),
                    options_json: "{}".into(),
                },
            )),
        };
        in_tx
            .send(Ok(encode_connect_frame(&agent_event).unwrap()))
            .await
            .unwrap();
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(false)).unwrap()))
            .await
            .unwrap();
        let session = tokio::spawn(run_byok_session(
            Arc::new(MockProvider),
            test_model(),
            RunInferenceRunRequest {
                conversation_id: "conv-agent-events".into(),
                ..Default::default()
            },
            1,
            ProxyBody::from_stream(ReceiverStream::new(in_rx)),
            ConnectFrameDecoder::default(),
            msg_tx,
            None,
            Duration::from_millis(1),
        ));

        let mut decoder = ConnectFrameDecoder::default();
        let mut accepts_agent_events = None;
        while let Some(chunk) = rx.recv().await {
            decoder.push(&chunk.unwrap());
            while let Some((flags, body)) = decoder.next_frame().unwrap() {
                if (flags & END_STREAM_FLAG) != 0 {
                    continue;
                }
                let msg = RunInferenceServerMessage::decode(body).unwrap();
                if let Some(ServerMsg::RunReady(ready)) = msg.message {
                    accepts_agent_events = Some(ready.accepts_agent_events);
                }
            }
        }
        let (end, err) = session.await.unwrap();
        assert!(matches!(end, SessionEnd::FinishRun { aborted: false, .. }));
        assert!(err.is_none());
        assert!(writer.await.unwrap());
        assert_eq!(accepts_agent_events, Some(true));
    }

    #[tokio::test]
    async fn concurrent_second_invocation_waits_for_first_call_to_prime_cache() {
        struct GatedFirstCallProvider {
            release_first: Arc<Notify>,
            events: Arc<Mutex<Vec<String>>>,
        }

        impl Provider for GatedFirstCallProvider {
            fn stream(
                &self,
                invocation: ModelInvocation,
                _cancellation: CancellationToken,
            ) -> crate::provider::ProviderStream {
                let release_first = self.release_first.clone();
                let events = self.events.clone();
                let call_id = invocation.call_id.clone();
                Box::pin(async_stream::try_stream! {
                    events.lock().unwrap().push(format!("start:{call_id}"));
                    if call_id == "inv-0" {
                        release_first.notified().await;
                        events.lock().unwrap().push("first_event:inv-0".into());
                    }
                    yield ModelEvent::TextDelta("ok".into());
                    yield ModelEvent::Done(crate::provider::FinishReason::Stop);
                })
            }
        }

        let release_first = Arc::new(Notify::new());
        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        let provider = Arc::new(GatedFirstCallProvider {
            release_first: release_first.clone(),
            events: events.clone(),
        });

        let (msg_tx, msg_rx) = mpsc::channel(32);
        let (tx, mut rx) = mpsc::channel(32);
        let writer = tokio::spawn(run_server_writer(msg_rx, tx, None));
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);

        let make_invoke = |id: &str, seq: u64| {
            encode_connect_frame(&RunInferenceClientMessage {
                append_seq: seq,
                message: Some(ClientMsg::InvokeModel(RunInferenceInvokeModel {
                    invocation_id: id.into(),
                    request: Some(crate::cursor::inference::codec::InferenceStreamRequest {
                        messages: vec![],
                        ..Default::default()
                    }),
                    purpose: 0,
                })),
            })
            .unwrap()
        };

        let session = tokio::spawn(run_byok_session(
            provider,
            test_model(),
            RunInferenceRunRequest {
                conversation_id: "conv-prime-gate".into(),
                ..Default::default()
            },
            1,
            ProxyBody::from_stream(ReceiverStream::new(in_rx)),
            ConnectFrameDecoder::default(),
            msg_tx,
            None,
            Duration::from_millis(1),
        ));

        in_tx.send(Ok(make_invoke("inv-0", 2))).await.unwrap();
        in_tx.send(Ok(make_invoke("inv-1", 3))).await.unwrap();

        // Give both tasks a chance to run; inv-1 must stay gated behind inv-0's first event.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(*events.lock().unwrap(), vec!["start:inv-0"]);

        release_first.notify_one();

        let mut ended = Vec::new();
        let mut decoder = ConnectFrameDecoder::default();
        while ended.len() < 2 {
            let chunk = rx.recv().await.unwrap().unwrap();
            decoder.push(&chunk);
            while let Some((flags, body)) = decoder.next_frame().unwrap() {
                if (flags & END_STREAM_FLAG) != 0 {
                    continue;
                }
                let msg = RunInferenceServerMessage::decode(body).unwrap();
                if let Some(ServerMsg::InvocationEnd(end)) = msg.message {
                    assert!(end.error.is_none());
                    ended.push(end.invocation_id);
                }
            }
        }
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(false)).unwrap()))
            .await
            .unwrap();
        while rx.recv().await.is_some() {}
        session.await.unwrap();
        writer.await.unwrap();

        let recorded = events.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec!["start:inv-0", "first_event:inv-0", "start:inv-1"]
        );
    }

    #[tokio::test]
    async fn cancelled_waiting_second_invocation_exits_promptly_while_first_call_is_priming() {
        struct HangingFirstProvider {
            started: Arc<Mutex<Vec<String>>>,
        }

        impl Provider for HangingFirstProvider {
            fn stream(
                &self,
                invocation: ModelInvocation,
                cancellation: CancellationToken,
            ) -> crate::provider::ProviderStream {
                let started = self.started.clone();
                let call_id = invocation.call_id.clone();
                Box::pin(async_stream::try_stream! {
                    started.lock().unwrap().push(call_id);
                    cancellation.cancelled().await;
                    yield ModelEvent::Done(crate::provider::FinishReason::Stop);
                })
            }
        }

        let started = Arc::new(Mutex::new(Vec::<String>::new()));
        let provider = Arc::new(HangingFirstProvider {
            started: started.clone(),
        });

        let (msg_tx, msg_rx) = mpsc::channel(32);
        let (tx, mut rx) = mpsc::channel(32);
        let writer = tokio::spawn(run_server_writer(msg_rx, tx, None));
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);

        let make_invoke = |id: &str, seq: u64| {
            encode_connect_frame(&RunInferenceClientMessage {
                append_seq: seq,
                message: Some(ClientMsg::InvokeModel(RunInferenceInvokeModel {
                    invocation_id: id.into(),
                    request: Some(crate::cursor::inference::codec::InferenceStreamRequest {
                        messages: vec![],
                        ..Default::default()
                    }),
                    purpose: 0,
                })),
            })
            .unwrap()
        };

        let session = tokio::spawn(run_byok_session(
            provider,
            test_model(),
            RunInferenceRunRequest {
                conversation_id: "conv-cancel-wait".into(),
                ..Default::default()
            },
            1,
            ProxyBody::from_stream(ReceiverStream::new(in_rx)),
            ConnectFrameDecoder::default(),
            msg_tx,
            None,
            Duration::from_millis(1),
        ));

        in_tx.send(Ok(make_invoke("inv-0", 2))).await.unwrap();
        in_tx.send(Ok(make_invoke("inv-1", 3))).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        in_tx
            .send(Ok(encode_connect_frame(&RunInferenceClientMessage {
                append_seq: 4,
                message: Some(ClientMsg::CancelInvocation(
                    crate::cursor::inference::codec::RunInferenceCancelInvocation {
                        invocation_id: "inv-1".into(),
                    },
                )),
            })
            .unwrap()))
            .await
            .unwrap();

        let mut decoder = ConnectFrameDecoder::default();
        let canceled_end = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let chunk = rx.recv().await.unwrap().unwrap();
                decoder.push(&chunk);
                while let Some((flags, body)) = decoder.next_frame().unwrap() {
                    if (flags & END_STREAM_FLAG) != 0 {
                        continue;
                    }
                    let msg = RunInferenceServerMessage::decode(body).unwrap();
                    if let Some(ServerMsg::InvocationEnd(end)) = msg.message {
                        if end.invocation_id == "inv-1" {
                            return end;
                        }
                    }
                }
            }
        })
        .await
        .expect("cancelled waiting invocation must end promptly");

        assert_eq!(canceled_end.error.as_ref().map(|e| e.code), Some(1));
        assert_eq!(*started.lock().unwrap(), vec!["inv-0"]);

        in_tx
            .send(Ok(encode_connect_frame(&finish_message(true)).unwrap()))
            .await
            .unwrap();
        while rx.recv().await.is_some() {}
        session.await.unwrap();
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn local_byok_trace_first_response_measures_provider_output_not_run_ready() {
        struct DelayedProvider;
        impl Provider for DelayedProvider {
            fn stream(&self, _: ModelInvocation, _: CancellationToken) -> ProviderStream {
                Box::pin(async_stream::try_stream! {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    yield ModelEvent::TextDelta("hello".into());
                    yield ModelEvent::Done(crate::provider::FinishReason::Stop);
                })
            }
        }

        let (_dir, service, start) = test_service(Arc::new(DelayedProvider)).await;
        let request_id = "88888888-8888-4888-8888-888888888888";
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(8);
        in_tx
            .send(Ok(encode_connect_frame(&start).unwrap()))
            .await
            .unwrap();
        in_tx
            .send(Ok(encode_connect_frame(&invocation_message()).unwrap()))
            .await
            .unwrap();
        let mut request = Request::new(ProxyBody::from_stream(ReceiverStream::new(in_rx)));
        request
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static(request_id));
        let response = service.handle(request).await;
        assert_eq!(response.status(), StatusCode::OK);

        let mut output = body_data_stream(response.into_body());
        let mut decoder = ConnectFrameDecoder::default();
        let mut saw_end = false;
        while !saw_end {
            decoder.push(&next_output(&mut output).await);
            while let Some((flags, payload)) = decoder.next_frame().unwrap() {
                assert_eq!(flags, 0);
                let msg = RunInferenceServerMessage::decode(payload).unwrap();
                if matches!(msg.message, Some(ServerMsg::InvocationEnd(_))) {
                    saw_end = true;
                }
            }
        }
        in_tx
            .send(Ok(encode_connect_frame(&finish_message(false)).unwrap()))
            .await
            .unwrap();
        assert_final_frame(output, None).await;

        let trace = wait_for_trace(&service.store, request_id).await;
        assert_eq!(trace.status, "completed");
        assert_eq!(trace.http_status, Some(200));
        assert!(
            trace.first_response_at_ms.unwrap() >= trace.received_at_ms + 20,
            "local_byok first_response_at_ms ({:?}) must reflect provider output, not RunReady at {}",
            trace.first_response_at_ms,
            trace.received_at_ms
        );
    }
}
