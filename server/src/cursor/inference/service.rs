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
use tokio::sync::{mpsc, Notify};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use crate::{
    api::cursor::proxy::remove_hop_by_hop_headers,
    local_app::proxy_host_allowed,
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
    translate::{to_model_invocation, ResponseTranslator},
};

const CURSOR_UPSTREAM: &str = "https://api2.cursor.sh";
const STREAM_CHANNEL_CAPACITY: usize = 64;
const SSE_ROUTE_WAIT: Duration = Duration::from_secs(2);
const UPSTREAM_SSE_TTL: Duration = Duration::from_secs(30);

pub enum BidiAppendRoute {
    Handled,
    ForwardUpstream,
    NotRunInference,
}

enum SseSession {
    Byok {
        in_tx: mpsc::Sender<Result<Bytes, ProxyError>>,
        out_rx: Option<mpsc::Receiver<Result<Bytes, ProxyError>>>,
    },
    Upstream(tokio::time::Instant),
}

#[derive(Clone)]
pub struct RunInferenceService {
    store: Store,
    provider: Arc<dyn Provider>,
    clients: NetworkClients,
    sse_sessions: Arc<Mutex<HashMap<String, SseSession>>>,
    sse_notify: Arc<Notify>,
}

impl RunInferenceService {
    pub fn new(store: Store, provider: Arc<dyn Provider>, clients: NetworkClients) -> Self {
        Self {
            store,
            provider,
            clients,
            sse_sessions: Arc::new(Mutex::new(HashMap::new())),
            sse_notify: Arc::new(Notify::new()),
        }
    }

    pub async fn try_route_existing_bidi_append(
        &self,
        request_id: &str,
        payload: &[u8],
    ) -> Option<BidiAppendRoute> {
        let sender = {
            let sessions = self
                .sse_sessions
                .lock()
                .expect("RunInference SSE sessions lock poisoned");
            match sessions.get(request_id)? {
                SseSession::Upstream(_) => return Some(BidiAppendRoute::ForwardUpstream),
                SseSession::Byok { in_tx, .. } => in_tx.clone(),
            }
        };
        let frame = encode_raw_connect_frame(0, payload);
        // If the session already closed, treat tail appends as safely consumed.
        let _ = sender.send(Ok(frame)).await;
        Some(BidiAppendRoute::Handled)
    }

    pub async fn try_start_bidi_append(
        &self,
        request_id: &str,
        payload: &[u8],
    ) -> BidiAppendRoute {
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
        let matched = match self.find_byok_model(&requested_model.model_id).await {
            Ok(model) => model,
            Err(error) => {
                tracing::error!(%error, request_id, "failed looking up BYOK model for RunInferenceSSE");
                return BidiAppendRoute::ForwardUpstream;
            }
        };
        let Some(model) = matched else {
            tracing::debug!(
                request_id,
                conversation_id = %run_request.conversation_id,
                model_id = %requested_model.model_id,
                "routing Cursor RunInference (http1_sse) to official upstream"
            );
            let mut sessions = self
                .sse_sessions
                .lock()
                .expect("RunInference SSE sessions lock poisoned");
            prune_stale_upstream_sessions(&mut sessions);
            sessions.insert(
                request_id.to_owned(),
                SseSession::Upstream(tokio::time::Instant::now()),
            );
            drop(sessions);
            self.sse_notify.notify_waiters();
            return BidiAppendRoute::ForwardUpstream;
        };

        tracing::info!(
            request_id,
            conversation_id = %run_request.conversation_id,
            model_id = %model.model_id,
            model_hash = %model.model_hash,
            "routing Cursor RunInference (http1_sse) to BYOK provider"
        );
        let (in_tx, in_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(STREAM_CHANNEL_CAPACITY);
        let (msg_tx, msg_rx) = mpsc::channel::<Option<ServerMsg>>(STREAM_CHANNEL_CAPACITY);
        let (byte_tx, byte_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(STREAM_CHANNEL_CAPACITY);
        {
            let mut sessions = self
                .sse_sessions
                .lock()
                .expect("RunInference SSE sessions lock poisoned");
            prune_stale_upstream_sessions(&mut sessions);
            sessions.insert(
                request_id.to_owned(),
                SseSession::Byok {
                    in_tx,
                    out_rx: Some(byte_rx),
                },
            );
        }
        self.sse_notify.notify_waiters();
        let sessions = self.sse_sessions.clone();
        let key = request_id.to_owned();
        let provider = self.provider.clone();
        tokio::spawn(run_server_writer(msg_rx, byte_tx));
        tokio::spawn(async move {
            run_byok_session(
                provider,
                model,
                run_request,
                message.append_seq,
                ProxyBody::from_stream(ReceiverStream::new(in_rx)),
                ConnectFrameDecoder::default(),
                Vec::new(),
                msg_tx,
            )
            .await;
            sessions
                .lock()
                .expect("RunInference SSE sessions lock poisoned")
                .remove(&key);
        });
        BidiAppendRoute::Handled
    }

    pub async fn take_sse_stream(
        &self,
        request_id: &str,
    ) -> Option<axum::response::Response<axum::body::Body>> {
        let deadline = tokio::time::Instant::now() + SSE_ROUTE_WAIT;
        loop {
            let notified = self.sse_notify.notified();
            {
                let mut sessions = self
                    .sse_sessions
                    .lock()
                    .expect("RunInference SSE sessions lock poisoned");
                match sessions.get_mut(request_id) {
                    Some(SseSession::Upstream(_)) => {
                        sessions.remove(request_id);
                        return None;
                    }
                    Some(SseSession::Byok { out_rx, .. }) => {
                        let rx = out_rx.take()?;
                        let stream = ReceiverStream::new(rx).map(|item| {
                            item.map_err(|error| std::io::Error::other(error.to_string()))
                        });
                        let response = axum::response::Response::builder()
                            .status(axum::http::StatusCode::OK)
                            .header(
                                axum::http::header::CONTENT_TYPE,
                                "application/connect+proto",
                            )
                            .header("x-cursor-agent-transport-mode", "http1_sse")
                            .body(axum::body::Body::from_stream(stream))
                            .expect("static RunInferenceSSE response");
                        return Some(response);
                    }
                    None => {}
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return None;
            }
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

        let Some(ClientMsg::RunRequest(run_request)) = first_message.message.clone() else {
            return self
                .forward_upstream(
                    original_uri,
                    parts.headers,
                    first_flags,
                    first_payload,
                    decoder.into_remaining_bytes(),
                    body,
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
                tracing::info!(
                    conversation_id = %run_request.conversation_id,
                    model_id = %model.model_id,
                    model_hash = %model.model_hash,
                    "routing Cursor RunInference (local_loop) to BYOK provider"
                );
                let leftover = drain_ready_frames(&mut decoder);
                self.handle_byok_run(model, run_request, first_message.append_seq, body, decoder, leftover)
            }
            None => {
                tracing::debug!(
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
        Ok(models.into_iter().find(|model| model.model_hash == model_id))
    }

    fn handle_byok_run(
        &self,
        model: ModelConfig,
        run_request: RunInferenceRunRequest,
        initial_client_seq: u64,
        body: ProxyBody,
        decoder: ConnectFrameDecoder,
        leftover: Vec<(u8, Bytes)>,
    ) -> Response<ProxyBody> {
        let (msg_tx, msg_rx) = mpsc::channel::<Option<ServerMsg>>(STREAM_CHANNEL_CAPACITY);
        let (byte_tx, byte_rx) = mpsc::channel::<Result<Bytes, ProxyError>>(STREAM_CHANNEL_CAPACITY);
        tokio::spawn(run_server_writer(msg_rx, byte_tx));
        let provider = self.provider.clone();
        tokio::spawn(async move {
            run_byok_session(provider, model, run_request, initial_client_seq, body, decoder, leftover, msg_tx).await;
        });
        connect_stream_response(ProxyBody::from_stream(ReceiverStream::new(byte_rx)))
    }

    async fn forward_upstream(
        &self,
        original_uri: hudsucker::hyper::Uri,
        mut headers: HeaderMap,
        first_flags: u8,
        first_payload: Bytes,
        buffered_remainder: Bytes,
        body: ProxyBody,
    ) -> Response<ProxyBody> {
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
                tracing::error!(%error, "failed building HTTP/2 client for RunInference upstream");
                return bad_gateway("upstream client unavailable");
            }
        };

        let first_frame = encode_raw_connect_frame(first_flags, &first_payload);
        let prefix = if buffered_remainder.is_empty() {
            vec![Ok::<Bytes, std::io::Error>(first_frame)]
        } else {
            vec![
                Ok::<Bytes, std::io::Error>(first_frame),
                Ok::<Bytes, std::io::Error>(buffered_remainder),
            ]
        };
        let outgoing = stream::iter(prefix).chain(
            body_data_stream(body)
                .map(|result| result.map_err(|error| std::io::Error::other(error.to_string()))),
        );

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
                tracing::error!(%error, "Cursor RunInference upstream HTTP/2 request failed");
                return bad_gateway("upstream RunInference failed");
            }
        };

        let status = upstream.status();
        let mut response_headers = upstream.headers().clone();
        response_headers.remove(header::CONTENT_LENGTH);
        remove_hop_by_hop_headers(&mut response_headers);

        let response_stream = upstream
            .bytes_stream()
            .map(|chunk| chunk.map_err(|error| ProxyError::Io(std::io::Error::other(error))));
        let mut response = Response::new(ProxyBody::from_stream(response_stream));
        *response.status_mut() = status;
        *response.headers_mut() = response_headers;
        response
    }
}

/// Assigns strictly monotonic `seq` values from a single task so concurrent
/// `invoke_model` / `heartbeat` replies can never arrive out of order.
async fn run_server_writer(
    mut msg_rx: mpsc::Receiver<Option<ServerMsg>>,
    byte_tx: mpsc::Sender<Result<Bytes, ProxyError>>,
) {
    let mut seq: u64 = 1;
    while let Some(item) = msg_rx.recv().await {
        let bytes = match item {
            Some(message) => {
                let envelope = RunInferenceServerMessage {
                    message: Some(message),
                    seq,
                };
                seq += 1;
                match encode_connect_frame(&envelope) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        tracing::error!(%error, "failed encoding RunInference server frame");
                        break;
                    }
                }
            }
            None => encode_end_stream(),
        };
        if byte_tx.send(Ok(bytes)).await.is_err() {
            break;
        }
    }
}

type ActiveInvocations = Arc<Mutex<HashMap<String, Arc<CancellationToken>>>>;

#[allow(clippy::too_many_arguments)]
async fn run_byok_session(
    provider: Arc<dyn Provider>,
    model: ModelConfig,
    run_request: RunInferenceRunRequest,
    initial_client_seq: u64,
    body: ProxyBody,
    mut decoder: ConnectFrameDecoder,
    leftover: Vec<(u8, Bytes)>,
    tx: mpsc::Sender<Option<ServerMsg>>,
) {
    let last_client_seq = Arc::new(AtomicU64::new(initial_client_seq));
    let run_id = uuid::Uuid::new_v4().to_string();
    let conversation_id = run_request.conversation_id.clone();

    let resolved_model = run_request
        .requested_model
        .clone()
        .unwrap_or_else(|| InferenceRequestedModel {
            model_id: model.model_hash.clone(),
            max_mode: false,
            parameters: Vec::new(),
            built_in_model: false,
        });

    let ready = RunInferenceRunReady {
        resolved_model: Some(resolved_model),
        supports_self_summary: false,
        routed_model_display_name: Some(model.display_name.clone()),
        prompt_model_metadata: Some(RunInferencePromptModelMetadata {
            vendor: model.model_type.as_str().into(),
            prompt_version: "latest".into(),
            agent_token_limit: model
                .context_window_tokens
                .and_then(|value| i32::try_from(value).ok()),
            persona: "anonymous".into(),
            effort_level: normalize_effort_level(model.reasoning_effort.as_deref()),
            supports_assistant_message_prefill: false,
            enable_line_numbers: true,
            self_identity_name: model.display_name.clone(),
        }),
        accepts_client_heartbeat: true,
        accepts_agent_events: false,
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

    if tx.send(Some(ServerMsg::RunReady(ready))).await.is_err() {
        return;
    }

    let active_invocations: ActiveInvocations = Arc::new(Mutex::new(HashMap::new()));
    let mut call_index: u64 = 0;

    for (flags, payload) in leftover {
        if !handle_client_frame(
            flags,
            payload,
            &provider,
            &model,
            &run_id,
            &conversation_id,
            &mut call_index,
            &active_invocations,
            &tx,
            &last_client_seq,
        )
        .await
        {
            cancel_all(&active_invocations);
            let _ = tx.send(None).await;
            return;
        }
    }

    let mut incoming = body_data_stream(body);
    while let Some(chunk) = incoming.next().await {
        let Ok(bytes) = chunk else {
            break;
        };
        decoder.push(&bytes);
        loop {
            match decoder.next_frame() {
                Ok(Some((flags, payload))) => {
                    if !handle_client_frame(
                        flags,
                        payload,
                        &provider,
                        &model,
                        &run_id,
                        &conversation_id,
                        &mut call_index,
                        &active_invocations,
                        &tx,
                        &last_client_seq,
                    )
                    .await
                    {
                        cancel_all(&active_invocations);
                        let _ = tx.send(None).await;
                        return;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    tracing::warn!(%error, "malformed RunInference client frame");
                    cancel_all(&active_invocations);
                    let _ = tx.send(None).await;
                    return;
                }
            }
        }
    }

    cancel_all(&active_invocations);
    let _ = tx.send(None).await;
}

#[allow(clippy::too_many_arguments)]
async fn handle_client_frame(
    flags: u8,
    payload: Bytes,
    provider: &Arc<dyn Provider>,
    model: &ModelConfig,
    run_id: &str,
    conversation_id: &str,
    call_index: &mut u64,
    active_invocations: &ActiveInvocations,
    tx: &mpsc::Sender<Option<ServerMsg>>,
    last_client_seq: &Arc<AtomicU64>,
) -> bool {
    let message = match decode_client_message(flags, &payload) {
        Ok(Some(message)) => message,
        Ok(None) => return false,
        Err(error) => {
            tracing::warn!(%error, "failed decoding RunInference client message");
            return false;
        }
    };

    if message.append_seq > 0 {
        last_client_seq.store(message.append_seq, Ordering::Release);
    }

    match message.message {
        Some(ClientMsg::InvokeModel(invoke)) => {
            let invocation_id = invoke.invocation_id.clone();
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
            let provider = provider.clone();
            let model = model.clone();
            let tx = tx.clone();
            let active = active_invocations.clone();
            let run_id = run_id.to_owned();
            let conversation_id = conversation_id.to_owned();
            tokio::spawn(async move {
                execute_invocation(
                    provider,
                    model,
                    run_id,
                    conversation_id,
                    invoke,
                    current_index,
                    cancel,
                    active,
                    tx,
                )
                .await;
            });
            true
        }
        Some(ClientMsg::CancelInvocation(cancel)) => {
            let token = active_invocations
                .lock()
                .expect("active invocations lock poisoned")
                .remove(&cancel.invocation_id);
            if let Some(token) = token {
                token.cancel();
            }
            true
        }
        Some(ClientMsg::FinishRun(_)) => false,
        Some(ClientMsg::ClientHeartbeat(_)) => tx
            .send(Some(ServerMsg::Heartbeat(RunInferenceHeartbeat {
                accepts_speculative_invocations: false,
                accepts_compressed_speculative_invocations: false,
                client_seq_acked: last_client_seq.load(Ordering::Acquire),
            })))
            .await
            .is_ok(),
        _ => true,
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_invocation(
    provider: Arc<dyn Provider>,
    model: ModelConfig,
    run_id: String,
    conversation_id: String,
    invoke: RunInferenceInvokeModel,
    provider_call_index: u64,
    cancel: Arc<CancellationToken>,
    active_invocations: ActiveInvocations,
    tx: mpsc::Sender<Option<ServerMsg>>,
) {
    let invocation_id = invoke.invocation_id;
    let Some(request) = invoke.request else {
        remove_active_if_current(&active_invocations, &invocation_id, &cancel);
        let _ = tx
            .send(Some(ServerMsg::InvocationEnd(RunInferenceInvocationEnd {
                invocation_id,
                error: Some(RunInferenceInvocationError {
                    code: 3,
                    message: "delta/compressed RunInference invocations are disabled".into(),
                }),
            })))
            .await;
        return;
    };

    let invocation = to_model_invocation(
        &run_id,
        &conversation_id,
        &invocation_id,
        provider_call_index,
        &model,
        &request,
    );
    let mut translator = ResponseTranslator::new(model.context_window_tokens);
    let mut stream = provider.stream(invocation, (*cancel).clone());
    let mut error_out = None;

    // Echo the invocation id up front so Cursor does not generate a random UUID and log a mismatch.
    if tx
        .send(Some(ServerMsg::InvocationResponse(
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
        remove_active_if_current(&active_invocations, &invocation_id, &cancel);
        return;
    }

    loop {
        let item = tokio::select! {
            () = cancel.cancelled() => break,
            next = stream.next() => match next {
                Some(item) => item,
                None => break,
            },
        };
        match item {
            Ok(event) => {
                let done = matches!(event, ModelEvent::Done(_));
                for response in translator.translate(event) {
                    if tx
                        .send(Some(ServerMsg::InvocationResponse(
                            RunInferenceInvocationResponse {
                                invocation_id: invocation_id.clone(),
                                response: Some(response),
                            },
                        )))
                        .await
                        .is_err()
                    {
                        remove_active_if_current(&active_invocations, &invocation_id, &cancel);
                        return;
                    }
                }
                if done {
                    break;
                }
            }
            Err(error) => {
                let message = error.to_string();
                let _ = tx
                    .send(Some(ServerMsg::InvocationResponse(
                        RunInferenceInvocationResponse {
                            invocation_id: invocation_id.clone(),
                            response: Some(ResponseTranslator::error_response(message.clone())),
                        },
                    )))
                    .await;
                error_out = Some(RunInferenceInvocationError { code: 13, message });
                break;
            }
        }
    }

    remove_active_if_current(&active_invocations, &invocation_id, &cancel);
    let _ = tx
        .send(Some(ServerMsg::InvocationEnd(RunInferenceInvocationEnd {
            invocation_id,
            error: error_out,
        })))
        .await;
}

fn prune_stale_upstream_sessions(sessions: &mut HashMap<String, SseSession>) {
    let now = tokio::time::Instant::now();
    sessions.retain(|_, session| match session {
        SseSession::Upstream(created_at) => now.duration_since(*created_at) < UPSTREAM_SSE_TTL,
        SseSession::Byok { .. } => true,
    });
}

fn normalize_effort_level(effort: Option<&str>) -> Option<String> {
    let effort = effort?.trim();
    matches!(
        effort,
        "low" | "medium" | "high" | "extra-high" | "xhigh" | "max"
    )
    .then(|| effort.to_owned())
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
            None => return Ok(None),
        }
    }
}

fn drain_ready_frames(decoder: &mut ConnectFrameDecoder) -> Vec<(u8, Bytes)> {
    let mut frames = Vec::new();
    while let Ok(Some(frame)) = decoder.next_frame() {
        frames.push(frame);
    }
    frames
}

fn body_data_stream(
    mut body: ProxyBody,
) -> impl Stream<Item = Result<Bytes, ProxyError>> + Send + 'static {
    stream::poll_fn(move |cx| loop {
        match Pin::new(&mut body).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Ok(data) = frame.into_data() {
                    return Poll::Ready(Some(Ok(data)));
                }
            }
            Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => return Poll::Ready(None),
            Poll::Pending => return Poll::Pending,
        }
    })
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
            InferenceMessageRole, InferenceStreamRequest, RunInferenceClientMessage,
            RunInferenceFinishRun,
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

    #[tokio::test]
    async fn byok_run_emits_ready_without_delta_streams_response_and_finishes() {
        let (msg_tx, msg_rx) = mpsc::channel(32);
        let (tx, mut rx) = mpsc::channel(32);
        let writer = tokio::spawn(run_server_writer(msg_rx, tx));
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
            Vec::new(),
            msg_tx,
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

    #[tokio::test]
    async fn sse_bridge_routes_run_inference_bidi_append_and_streams_ready() {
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
        let service = RunInferenceService::new(store, Arc::new(MockProvider), clients);

        let start_payload = RunInferenceClientMessage {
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
        }
        .encode_to_vec();

        // Must fail AgentClientMessage decode just like Cursor's real http1_sse BidiAppend.
        assert!(matches!(
            service.try_start_bidi_append("req-sse", &start_payload).await,
            BidiAppendRoute::Handled
        ));

        let response = service.take_sse_stream("req-sse").await.expect("sse stream");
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
}
