//! Implements Cursor HTTP endpoints for the `local_loop` (`RunInference`) runtime.
use axum::{
    body::{to_bytes, Body, Bytes},
    extract::{DefaultBodyLimit, Extension, State},
    http::{header, HeaderValue, Request, Response, StatusCode},
    routing::{get, post},
    Router,
};
use tower_http::decompression::RequestDecompressionLayer;

use crate::{
    api::cursor::{
        bidi,
        proxy::{self, CursorProxy},
    },
    cursor::{
        inference::{BidiAppendRoute, SseRoute},
        protocol::{
            connect,
            proto::{agent::v1 as agent, aiserver::v1 as ai},
        },
        services::{
            account, commit_message, entitlement::FreeEntitlementCache, knowledge, model_catalog,
            tab,
        },
        CursorState,
    },
    Result,
};

pub fn router(state: CursorState, clients: crate::network::NetworkClients) -> Result<Router> {
    let proxy = CursorProxy::cursor(clients);
    let knowledge = knowledge::KnowledgeService::managed()?;
    Ok(router_with_proxy(state, proxy, knowledge))
}

fn router_with_proxy(
    state: CursorState,
    proxy: CursorProxy,
    knowledge_service: knowledge::KnowledgeService,
) -> Router {
    let web_cache = state.web_cache().router();
    let free_entitlements = FreeEntitlementCache::default();
    Router::new()
        .route("/__byok-api__/healthz", get(health))
        .route("/favicon.ico", get(favicon))
        .route(
            super::routes::RUN_INFERENCE_SSE,
            post(run_inference_sse_handler),
        )
        .route(
            super::routes::RECORD_AGENT_FOLLOWUP_CLASSIFICATION,
            post(record_agent_followup_classification),
        )
        .route(
            super::routes::RECORD_AGENT_POST_TURN_LABELING,
            post(record_agent_post_turn_labeling),
        )
        .route(super::routes::BIDI_APPEND, post(bidi_handler))
        .route(
            super::routes::AVAILABLE_MODELS,
            post(model_catalog::available_models),
        )
        .route(
            super::routes::AGENT_GET_USABLE_MODELS,
            post(model_catalog::usable_models),
        )
        .route(
            super::routes::AI_GET_USABLE_MODELS,
            post(model_catalog::usable_models),
        )
        .route(
            super::routes::WRITE_GIT_COMMIT_MESSAGE,
            post(commit_message::write_git_commit_message),
        )
        .route(super::routes::IS_CONNECTED, post(is_connected))
        .route(
            super::routes::AGENT_DEFAULT_MODEL_FOR_CLI,
            post(model_catalog::default_model_for_cli),
        )
        .route(
            super::routes::AI_DEFAULT_MODEL_FOR_CLI,
            post(model_catalog::default_model_for_cli),
        )
        .route(
            super::routes::AI_DEFAULT_MODEL,
            post(model_catalog::default_model),
        )
        .route(
            super::routes::DEFAULT_MODEL_NUDGE_DATA,
            post(model_catalog::default_model_nudge),
        )
        .route(
            super::routes::NEW_CHAT_NUDGE_MODEL_PICKER,
            post(model_catalog::new_chat_model_nudge),
        )
        .route(super::routes::GET_EMAIL, post(account::get_email))
        .route(super::routes::GET_USER_META, post(account::get_user_meta))
        .route(super::routes::GET_ME, post(account::get_me))
        .route(super::routes::GET_TEAMS, post(account::get_teams))
        .route(
            super::routes::GET_USER_PROFILE,
            post(account::get_user_profile),
        )
        .route(
            super::routes::GET_CURRENT_PERIOD_USAGE,
            post(account::current_period_usage),
        )
        .route(
            super::routes::GET_USAGE_LIMIT_STATUS,
            post(account::usage_limit_status),
        )
        .route(super::routes::KNOWLEDGE_BASE_ADD, post(knowledge::add))
        .route(super::routes::KNOWLEDGE_BASE_LIST, post(knowledge::list))
        .route(
            super::routes::KNOWLEDGE_BASE_UPDATE,
            post(knowledge::update),
        )
        .route(
            super::routes::KNOWLEDGE_BASE_REMOVE,
            post(knowledge::remove),
        )
        .route(
            super::routes::FULL_STRIPE_PROFILE,
            get(account::stripe_profile),
        )
        .route(super::routes::STRIPE_PROFILE, get(account::stripe_profile))
        .merge(tab::router())
        .route_layer(DefaultBodyLimit::disable())
        .route_layer(RequestDecompressionLayer::new())
        .fallback(proxy::forward)
        .method_not_allowed_fallback(proxy::forward)
        .layer(Extension(proxy))
        .layer(Extension(knowledge_service))
        .layer(Extension(free_entitlements))
        .with_state(state)
        .merge(web_cache)
}

async fn health() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn favicon() -> StatusCode {
    StatusCode::NO_CONTENT
}

/// `NetworkService/IsConnected` probe; always report connected so slow local
/// BYOK calls (e.g. commit message generation) are never cancelled by the probe.
async fn is_connected() -> Result<Response<Body>> {
    let payload = connect::encode_message(&ai::IsConnectedResponse {})?;
    let mut response = Response::new(Body::from(payload));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    Ok(response)
}

async fn run_inference_sse_handler(
    State(state): State<CursorState>,
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let (parts, body) = buffered(request).await?;
    let req: agent::BidiRequestId = connect::decode_unary(&body)?;
    match state.run_inference().take_sse_route(&req.request_id).await {
        SseRoute::Byok(response) => Ok(response),
        SseRoute::Official(official) => {
            let response = match proxy::forward(
                Extension(proxy),
                Request::from_parts(parts, Body::from(body)),
            )
            .await
            {
                Ok(response) => response,
                Err(error) => {
                    official.fail(&error.to_string());
                    return Err(error);
                }
            };
            Ok(official.wrap_response(response))
        }
        SseRoute::Conflict => {
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::CONFLICT;
            Ok(response)
        }
    }
}

async fn bidi_handler(
    State(state): State<CursorState>,
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let (parts, body) = buffered(request).await?;
    let append: ai::BidiAppendRequest = connect::decode_unary(&body)?;
    let (request_id, payload) = bidi::extract_payload(&append)?;
    let service = state.run_inference();
    if let Some(route) = service
        .try_route_existing_bidi_append(request_id, &payload)
        .await
    {
        return match route {
            BidiAppendRoute::Handled => Ok(bidi::append_response()),
            BidiAppendRoute::ForwardUpstream | BidiAppendRoute::NotRunInference => {
                proxy::forward(
                    Extension(proxy),
                    Request::from_parts(parts, Body::from(body)),
                )
                .await
            }
        };
    }
    match service.try_start_bidi_append(request_id, &payload).await {
        BidiAppendRoute::Handled => Ok(bidi::append_response()),
        BidiAppendRoute::ForwardUpstream | BidiAppendRoute::NotRunInference => {
            proxy::forward(
                Extension(proxy),
                Request::from_parts(parts, Body::from(body)),
            )
            .await
        }
    }
}

async fn buffered(request: Request<Body>) -> Result<(axum::http::request::Parts, Bytes)> {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, usize::MAX)
        .await
        .map_err(|error| crate::Error::Protocol(format!("cannot read request body: {error}")))?;
    Ok((parts, body))
}

#[derive(Clone, PartialEq, prost::Message)]
struct FollowupClassificationMeta {
    #[prost(string, tag = "1")]
    request_id: String,
    #[prost(string, optional, tag = "6")]
    model_name: Option<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PostTurnLabelingMeta {
    #[prost(string, tag = "1")]
    request_id: String,
    #[prost(string, optional, tag = "5")]
    model_name: Option<String>,
}

#[derive(serde::Deserialize)]
struct LabelingJsonMeta {
    #[serde(default, alias = "requestId", alias = "request_id")]
    request_id: String,
    #[serde(default, alias = "modelName", alias = "model_name")]
    model_name: Option<String>,
}

async fn record_agent_followup_classification(
    State(state): State<CursorState>,
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let (parts, body) = buffered(request).await?;
    let (request_id, model_name) = if is_json_content_type(&parts.headers) {
        serde_json::from_slice::<LabelingJsonMeta>(&body)
            .map(|meta| (Some(meta.request_id), meta.model_name))
            .unwrap_or((None, None))
    } else {
        connect::decode_unary::<FollowupClassificationMeta>(&body)
            .map(|meta| (Some(meta.request_id), meta.model_name))
            .unwrap_or((None, None))
    };
    handle_byok_labeling_rpc(
        &state,
        proxy,
        parts,
        body,
        request_id.as_deref(),
        model_name.as_deref(),
    )
    .await
}

async fn record_agent_post_turn_labeling(
    State(state): State<CursorState>,
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let (parts, body) = buffered(request).await?;
    let (request_id, model_name) = if is_json_content_type(&parts.headers) {
        serde_json::from_slice::<LabelingJsonMeta>(&body)
            .map(|meta| (Some(meta.request_id), meta.model_name))
            .unwrap_or((None, None))
    } else {
        connect::decode_unary::<PostTurnLabelingMeta>(&body)
            .map(|meta| (Some(meta.request_id), meta.model_name))
            .unwrap_or((None, None))
    };
    handle_byok_labeling_rpc(
        &state,
        proxy,
        parts,
        body,
        request_id.as_deref(),
        model_name.as_deref(),
    )
    .await
}

async fn handle_byok_labeling_rpc(
    state: &CursorState,
    proxy: CursorProxy,
    parts: axum::http::request::Parts,
    body: Bytes,
    proto_request_id: Option<&str>,
    model_name: Option<&str>,
) -> Result<Response<Body>> {
    let request_id = proto_request_id
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .or_else(|| {
            parts
                .headers
                .get("x-request-id")
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|id| !id.is_empty())
        });
    if is_byok_labeling_request(state, request_id, model_name).await? {
        return Ok(empty_unary_response(&parts.headers));
    }
    proxy::forward(
        Extension(proxy),
        Request::from_parts(parts, Body::from(body)),
    )
    .await
}

async fn is_byok_labeling_request(
    state: &CursorState,
    request_id: Option<&str>,
    model_name: Option<&str>,
) -> Result<bool> {
    if let Some(hash) = model_name.map(str::trim).filter(|value| !value.is_empty()) {
        if state.store().model(hash).await?.is_some() {
            return Ok(true);
        }
    }
    if let Some(id) = request_id {
        if let Some(trace) = state.store().cursor_trace(id).await? {
            if trace.route == "local_byok" {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn is_json_content_type(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|ct| ct.to_ascii_lowercase().contains("json"))
}

fn empty_unary_response(request_headers: &axum::http::HeaderMap) -> Response<Body> {
    let (content_type, payload) = if is_json_content_type(request_headers) {
        ("application/json", Bytes::from_static(b"{}"))
    } else {
        ("application/proto", Bytes::new())
    };
    let mut response = Response::new(Body::from(payload));
    *response.status_mut() = StatusCode::OK;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use axum::routing::post as axum_post;
    use prost::Message as _;
    use tempfile::tempdir;
    use tokio::net::TcpListener;
    use tower::ServiceExt;

    use crate::{
        model::{ModelConfigInput, ModelType},
        network::NetworkClients,
        provider::{ModelEvent, Provider, ProviderStream},
        search::WebCache,
        store::Store,
    };

    struct DummyProvider;
    impl Provider for DummyProvider {
        fn stream(
            &self,
            _: crate::model::ModelInvocation,
            _: tokio_util::sync::CancellationToken,
        ) -> ProviderStream {
            Box::pin(futures_util::stream::empty::<Result<ModelEvent>>())
        }
    }

    async fn test_router() -> (tempfile::TempDir, Router, Store, Arc<AtomicUsize>, String) {
        let dir = tempdir().unwrap();
        let db = dir.path().join("test.db");
        let store = Store::connect(&format!("sqlite://{}?mode=rwc", db.display()))
            .await
            .unwrap();
        let model = store
            .create_model(&ModelConfigInput {
                sort_order: 0,
                display_name: "BYOK Test".into(),
                group_name: None,
                model_type: ModelType::OpenAi,
                base_url: "http://127.0.0.1:9999".into(),
                use_full_url: false,
                api_key: "sk-test".into(),
                tooltip_data: "tip".into(),
                model_id: "gpt-test".into(),
                reasoning_effort: Some("high".into()),
                openai_endpoint: "/v1/responses".into(),
                openai_extra_params_enabled: false,
                openai_extra_params: serde_json::json!({}),
                custom_headers_enabled: false,
                custom_headers: serde_json::json!({}),
                anthropic_extra_params_enabled: false,
                anthropic_extra_params: serde_json::json!({}),
                context_window_tokens: None,
                max_completion_tokens: None,
                anthropic_max_tokens: None,
                anthropic_thinking_effort: None,
                thinking_budget_tokens: None,
            })
            .await
            .unwrap();

        let upstream_hits = Arc::new(AtomicUsize::new(0));
        let hits = upstream_hits.clone();
        let upstream_app = Router::new().fallback(axum_post(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (
                    [(header::CONTENT_TYPE, "application/proto")],
                    Bytes::from_static(b"upstream"),
                )
            }
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, upstream_app).await;
        });

        let clients = NetworkClients::new(store.clone());
        let provider: Arc<dyn Provider> = Arc::new(DummyProvider);
        let run_inference = crate::cursor::inference::RunInferenceService::new(
            store.clone(),
            provider.clone(),
            clients.clone(),
        );
        let state = CursorState::new(store.clone(), provider, WebCache::default(), run_inference);
        let proxy = CursorProxy::for_upstream(clients, format!("http://{addr}"));
        let knowledge = knowledge::KnowledgeService::with_root(dir.path().join("rules")).unwrap();
        let app = router_with_proxy(state, proxy, knowledge);
        (dir, app, store, upstream_hits, model.model_hash)
    }

    #[tokio::test]
    async fn byok_labeling_rpcs_are_intercepted_locally_without_upstream_leak() {
        let (_dir, app, store, upstream_hits, model_hash) = test_router().await;

        // 1. Matched by BYOK model_hash on FollowupClassification
        let body = FollowupClassificationMeta {
            request_id: "req-byok-1".into(),
            model_name: Some(model_hash.clone()),
        }
        .encode_to_vec();
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(super::super::routes::RECORD_AGENT_FOLLOWUP_CLASSIFICATION)
                    .header(header::CONTENT_TYPE, "application/proto")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            Bytes::new()
        );
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);

        // 2. Matched by recorded local_byok trace even if model_name is missing/deleted
        store
            .start_cursor_trace("req-byok-2", Some("conv-1"), "local_byok", Some("m"), 100)
            .await
            .unwrap();
        let body = PostTurnLabelingMeta {
            request_id: "req-byok-2".into(),
            model_name: Some("deleted-hash".into()),
        }
        .encode_to_vec();
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(super::super::routes::RECORD_AGENT_POST_TURN_LABELING)
                    .header(header::CONTENT_TYPE, "application/proto")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            Bytes::new()
        );
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);

        // 3. JSON Connect unary BYOK request also intercepts cleanly with `{}`
        let json_body = serde_json::json!({
            "requestId": "req-byok-json",
            "modelName": model_hash,
        })
        .to_string();
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(super::super::routes::RECORD_AGENT_POST_TURN_LABELING)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            Bytes::from_static(b"{}")
        );
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);

        // 4. Official model request forwards upstream transparently
        let body = FollowupClassificationMeta {
            request_id: "req-official-1".into(),
            model_name: Some("default".into()),
        }
        .encode_to_vec();
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(super::super::routes::RECORD_AGENT_FOLLOWUP_CLASSIFICATION)
                    .header(header::CONTENT_TYPE, "application/proto")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            Bytes::from_static(b"upstream")
        );
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 1);
    }
}
