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
            account, commit_message, entitlement::FreeEntitlementCache, knowledge, model_catalog, tab,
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
        SseRoute::Passthrough => {
            proxy::forward(
                Extension(proxy),
                Request::from_parts(parts, Body::from(body)),
            )
            .await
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
