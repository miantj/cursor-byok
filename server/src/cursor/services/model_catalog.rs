//! Publishes the configured model catalog to Cursor.
use std::sync::{Mutex, OnceLock};

use axum::{
    body::{to_bytes, Body},
    extract::{Extension, State},
    http::{header, HeaderValue, Request, Response, StatusCode},
};
use prost::Message;

struct CachedUpstreamCatalog {
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
}

fn available_models_cache() -> &'static Mutex<Option<CachedUpstreamCatalog>> {
    static CACHE: OnceLock<Mutex<Option<CachedUpstreamCatalog>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(None))
}

fn usable_models_cache() -> &'static Mutex<Option<CachedUpstreamCatalog>> {
    static CACHE: OnceLock<Mutex<Option<CachedUpstreamCatalog>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(None))
}

fn store_cached_upstream(
    cache: &Mutex<Option<CachedUpstreamCatalog>>,
    upstream: &proxy::BufferedResponse,
) {
    if let Ok(mut guard) = cache.lock() {
        *guard = Some(CachedUpstreamCatalog {
            headers: upstream.headers.clone(),
            body: upstream.body.clone(),
        });
    }
}

fn load_cached_upstream(
    cache: &Mutex<Option<CachedUpstreamCatalog>>,
) -> Option<proxy::BufferedResponse> {
    let guard = cache.lock().ok()?;
    let cached = guard.as_ref()?;
    Some(proxy::BufferedResponse {
        status: StatusCode::OK,
        headers: cached.headers.clone(),
        body: cached.body.clone(),
    })
}

use crate::{
    api::cursor::proxy::{self, CursorProxy},
    cursor::{
        protocol::{connect, proto::agent::v1 as agent},
        CursorState,
    },
    model::{format_token_count, parse_token_count, ModelConfig, ModelType},
    Error, Result,
};

#[derive(Clone, PartialEq, Message)]
struct AvailableModelsAddition {
    #[prost(string, repeated, tag = "1")]
    model_names: Vec<String>,
    #[prost(message, repeated, tag = "2")]
    models: Vec<AvailableModel>,
}

#[derive(Clone, PartialEq, Message)]
struct AvailableModel {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bool, tag = "2")]
    default_on: bool,
    #[prost(bool, optional, tag = "5")]
    supports_agent: Option<bool>,
    #[prost(int32, optional, tag = "6")]
    degradation_status: Option<i32>,
    #[prost(message, optional, tag = "8")]
    tooltip_data: Option<TooltipData>,
    #[prost(bool, optional, tag = "9")]
    supports_thinking: Option<bool>,
    #[prost(bool, optional, tag = "10")]
    supports_images: Option<bool>,
    #[prost(bool, optional, tag = "14")]
    supports_max_mode: Option<bool>,
    #[prost(string, optional, tag = "17")]
    client_display_name: Option<String>,
    #[prost(string, optional, tag = "18")]
    server_model_name: Option<String>,
    #[prost(bool, optional, tag = "19")]
    supports_non_max_mode: Option<bool>,
    #[prost(message, optional, tag = "20")]
    tooltip_data_for_max_mode: Option<TooltipData>,
    #[prost(bool, optional, tag = "21")]
    is_recommended_for_background_composer: Option<bool>,
    #[prost(bool, optional, tag = "22")]
    supports_plan_mode: Option<bool>,
    #[prost(string, optional, tag = "24")]
    inputbox_short_model_name: Option<String>,
    #[prost(bool, optional, tag = "25")]
    supports_sandboxing: Option<bool>,
    #[prost(bool, optional, tag = "26")]
    supports_cmd_k: Option<bool>,
    #[prost(message, repeated, tag = "29")]
    parameter_definitions: Vec<ModelParameterDefinition>,
    #[prost(message, repeated, tag = "30")]
    variants: Vec<ModelVariant>,
    #[prost(string, repeated, tag = "36")]
    legacy_slugs: Vec<String>,
    #[prost(int32, optional, tag = "38")]
    named_model_section_index: Option<i32>,
    #[prost(string, optional, tag = "41")]
    vendor_name: Option<String>,
    #[prost(message, optional, tag = "42")]
    vendor: Option<AvailableModelVendor>,
    #[prost(message, repeated, tag = "48")]
    model_picker_badges: Vec<ModelPickerBadge>,
}

#[derive(Clone, PartialEq, Message)]
struct TooltipData {
    #[prost(string, optional, tag = "7")]
    markdown_content: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct ModelParameterDefinition {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(string, optional, tag = "3")]
    markdown_tooltip: Option<String>,
    #[prost(message, optional, tag = "4")]
    parameter_type: Option<ModelParameterType>,
    #[prost(bool, optional, tag = "5")]
    is_cycleable_by_hotkey: Option<bool>,
}

#[derive(Clone, PartialEq, Message)]
struct ModelParameterType {
    #[prost(message, optional, tag = "1")]
    boolean_parameter: Option<BooleanParameter>,
    #[prost(message, optional, tag = "2")]
    enum_parameter: Option<EnumParameter>,
}

#[derive(Clone, PartialEq, Message)]
struct BooleanParameter {
    #[prost(message, repeated, tag = "1")]
    values: Vec<BooleanParameterValue>,
}

#[derive(Clone, PartialEq, Message)]
struct BooleanParameterValue {
    #[prost(string, tag = "1")]
    value: String,
    #[prost(string, optional, tag = "2")]
    display_name: Option<String>,
    #[prost(bool, optional, tag = "3")]
    increases_model_cost: Option<bool>,
}

#[derive(Clone, PartialEq, Message)]
struct EnumParameter {
    #[prost(message, repeated, tag = "1")]
    values: Vec<EnumParameterValue>,
}

#[derive(Clone, PartialEq, Message)]
struct EnumParameterValue {
    #[prost(string, tag = "1")]
    value: String,
    #[prost(string, optional, tag = "2")]
    display_name: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct ModelVariant {
    #[prost(message, repeated, tag = "1")]
    parameter_values: Vec<ModelParameterValue>,
    #[prost(string, tag = "2")]
    display_name: String,
    #[prost(bool, tag = "3")]
    is_max_mode: bool,
    #[prost(bool, optional, tag = "4")]
    is_default_max_config: Option<bool>,
    #[prost(bool, optional, tag = "5")]
    is_default_non_max_config: Option<bool>,
    #[prost(message, optional, tag = "6")]
    tooltip_data: Option<TooltipData>,
    #[prost(string, optional, tag = "8")]
    display_name_outside_picker: Option<String>,
    #[prost(string, optional, tag = "9")]
    variant_string_representation: Option<String>,
    #[prost(string, optional, tag = "11")]
    legacy_slug: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct ModelParameterValue {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(string, tag = "2")]
    value: String,
}

#[derive(Clone, PartialEq, Message)]
struct ModelPickerBadge {
    #[prost(string, tag = "1")]
    label: String,
    #[prost(int32, tag = "2")]
    variant: i32,
    #[prost(bool, tag = "3")]
    dismiss_on_selection: bool,
}

#[derive(Clone, PartialEq, Message)]
struct AvailableModelVendor {
    #[prost(int32, tag = "1")]
    id: i32,
    #[prost(string, tag = "2")]
    display_name: String,
}

#[derive(Clone, PartialEq, Message)]
struct UsableModelsAddition {
    #[prost(message, repeated, tag = "1")]
    models: Vec<agent::ModelDetails>,
}

#[derive(Clone, PartialEq, Message)]
struct DefaultModelResponse {
    #[prost(string, tag = "1")]
    model: String,
    #[prost(string, tag = "2")]
    thinking_model: String,
    #[prost(bool, tag = "3")]
    max_mode: bool,
    #[prost(string, tag = "4")]
    next_default_set_date: String,
}

#[derive(Clone, PartialEq, Message)]
struct DefaultModelNudgeDataResponse {
    #[prost(string, tag = "1")]
    nudge_date: String,
    #[prost(bool, tag = "2")]
    should_default_switch_on_new_chat: bool,
    #[prost(string, repeated, tag = "3")]
    models_with_no_default_switch: Vec<String>,
    #[prost(string, tag = "4")]
    conversion_model_override: String,
}

const CLI_LOCAL_MODEL_API_KEY: &str = "cursor-byok-local";

const CONTEXTS: [(&str, &str); 5] = [
    ("200k", "200K"),
    ("356k", "356K"),
    ("500k", "500K"),
    ("800k", "800K"),
    ("1m", "1M"),
];
const EFFORTS: [(&str, &str); 5] = [
    ("low", "Low"),
    ("medium", "Medium"),
    ("high", "High"),
    ("xhigh", "Extra High"),
    ("max", "Max"),
];
const DEFAULT_CONTEXT: &str = "200k";

fn context_options(context_window_tokens: Option<u64>) -> Vec<(String, String)> {
    let mut contexts = CONTEXTS
        .into_iter()
        .map(|(value, display_name)| (value.to_owned(), display_name.to_owned()))
        .collect::<Vec<_>>();
    if let Some(tokens) = context_window_tokens {
        let value = tokens.to_string();
        let duplicate = contexts
            .iter()
            .any(|(existing, _)| parse_token_count(existing) == Some(tokens));
        if !duplicate {
            contexts.push((value, format!("{} (Custom)", format_token_count(tokens))));
        }
    }
    contexts
}

pub async fn available_models(
    State(state): State<CursorState>,
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let models = state.store().models().await?;
    tracing::debug!(
        model_count = models.len(),
        "appending BYOK models to Cursor AvailableModels"
    );
    let local = AvailableModelsAddition {
        model_names: models
            .iter()
            .map(|model| model.model_hash.clone())
            .collect(),
        models: models.iter().map(available_model).collect(),
    }
    .encode_to_vec();
    forward_or_cached_merge(
        &proxy,
        request,
        available_models_cache(),
        local,
        "AvailableModels",
    )
    .await
}

pub async fn usable_models(
    State(state): State<CursorState>,
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let models = state.store().models().await?;
    tracing::debug!(
        model_count = models.len(),
        "appending BYOK models to Cursor GetUsableModels"
    );
    let local = UsableModelsAddition {
        models: models.iter().map(usable_model).collect(),
    }
    .encode_to_vec();
    forward_or_cached_merge(
        &proxy,
        request,
        usable_models_cache(),
        local,
        "GetUsableModels",
    )
    .await
}

pub async fn default_model_for_cli(State(state): State<CursorState>) -> Result<Response<Body>> {
    let models = state.store().models().await?;
    let preferred = latest_preferred_model_hash(&state).await;
    Ok(local_response(
        agent::GetDefaultModelForCliResponse {
            model: default_model_details(&models, preferred.as_deref()),
        }
        .encode_to_vec(),
    ))
}

pub async fn default_model(State(state): State<CursorState>) -> Result<Response<Body>> {
    let models = state.store().models().await?;
    let preferred = latest_preferred_model_hash(&state).await;
    Ok(local_response(
        default_model_response(&models, preferred.as_deref()).encode_to_vec(),
    ))
}

pub async fn default_model_nudge(State(state): State<CursorState>) -> Result<Response<Body>> {
    let models = state.store().models().await?;
    Ok(local_response(
        default_model_nudge_response(&models).encode_to_vec(),
    ))
}

pub async fn new_chat_model_nudge(request: Request<Body>) -> Result<Response<Body>> {
    to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(|error| Error::Protocol(format!("cannot read request body: {error}")))?;
    // Always empty: this route is local-only, and a delayed upstream nudge can overwrite a
    // model selected after the RPC started (including Auto → BYOK races).
    Ok(local_response(
        agent::GetNewChatNudgeParameterizedModelPickerResponse::default().encode_to_vec(),
    ))
}

async fn latest_preferred_model_hash(state: &CursorState) -> Option<String> {
    match state.store().latest_model_hash().await {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(%error, "cannot read latest model hash for GetDefaultModel");
            None
        }
    }
}

fn configured_effort(model: &ModelConfig) -> Option<&str> {
    match model.model_type {
        ModelType::OpenAi => model.reasoning_effort.as_deref(),
        ModelType::Anthropic => model.anthropic_thinking_effort.as_deref(),
    }
}

fn effort_prefers_aggressive_default(model: &ModelConfig) -> bool {
    matches!(configured_effort(model), Some("xhigh" | "max"))
}

fn default_model_details(
    models: &[ModelConfig],
    preferred: Option<&str>,
) -> Option<agent::ModelDetails> {
    let model_id = default_model_id(models, preferred);
    models
        .iter()
        .find(|model| model.model_hash == model_id)
        .map(usable_model)
}

fn default_model_id<'a>(models: &'a [ModelConfig], preferred: Option<&str>) -> &'a str {
    if let Some(preferred) = preferred.filter(|id| !id.is_empty()) {
        if let Some(model) = models.iter().find(|model| model.model_hash == preferred) {
            return model.model_hash.as_str();
        }
    }
    // Prefer a stable high/unset config over xhigh/max so GetDefaultModel does not yank
    // the picker to Extra High when several local entries share a provider model.
    models
        .iter()
        .find(|model| !effort_prefers_aggressive_default(model))
        .or_else(|| models.first())
        .map(|model| model.model_hash.as_str())
        .unwrap_or_default()
}

fn default_model_response(models: &[ModelConfig], preferred: Option<&str>) -> DefaultModelResponse {
    let model = default_model_id(models, preferred).to_owned();
    DefaultModelResponse {
        thinking_model: model.clone(),
        model,
        max_mode: false,
        next_default_set_date: String::new(),
    }
}

fn default_model_nudge_response(models: &[ModelConfig]) -> DefaultModelNudgeDataResponse {
    DefaultModelNudgeDataResponse {
        nudge_date: "0".into(),
        should_default_switch_on_new_chat: false,
        models_with_no_default_switch: models
            .iter()
            .map(|model| model.model_hash.clone())
            .collect(),
        conversion_model_override: String::new(),
    }
}

async fn forward_or_cached_merge(
    proxy: &CursorProxy,
    request: Request<Body>,
    cache: &Mutex<Option<CachedUpstreamCatalog>>,
    local: Vec<u8>,
    endpoint: &str,
) -> Result<Response<Body>> {
    match proxy::forward_buffered(proxy, request).await {
        Ok(upstream) if upstream.status.is_success() => {
            store_cached_upstream(cache, &upstream);
            merge_response(upstream, local)
        }
        Ok(upstream) => merge_with_cache_fallback(cache, Some(upstream.status), local, endpoint),
        Err(error) => {
            tracing::warn!(endpoint, %error, "Cursor model catalog upstream unavailable");
            merge_with_cache_fallback(cache, None, local, endpoint)
        }
    }
}

fn merge_with_cache_fallback(
    cache: &Mutex<Option<CachedUpstreamCatalog>>,
    rejected_status: Option<StatusCode>,
    extra: Vec<u8>,
    endpoint: &str,
) -> Result<Response<Body>> {
    if let Some(cached) = load_cached_upstream(cache) {
        tracing::warn!(
            endpoint,
            status = ?rejected_status,
            "reusing cached upstream catalog after transient failure"
        );
        return merge_response(cached, extra);
    }
    tracing::warn!(
        endpoint,
        status = ?rejected_status,
        "no cached upstream catalog available; using local catalog"
    );
    Ok(local_response(extra))
}

fn merge_response(upstream: proxy::BufferedResponse, extra: Vec<u8>) -> Result<Response<Body>> {
    if !upstream.status.is_success() {
        tracing::warn!(status = %upstream.status, "Cursor model catalog upstream rejected request; using local catalog");
        return Ok(local_response(extra));
    }
    let body = connect::append_unary(&upstream.body, &extra)?;
    Ok(upstream.with_body(body))
}

fn local_response(body: Vec<u8>) -> Response<Body> {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    response
}

fn available_model(model: &ModelConfig) -> AvailableModel {
    let contexts = context_options(model.context_window_tokens);
    let tooltip = model_tooltip(model);
    let default_effort = catalog_default_effort(model);
    let variants = model_variants(
        &model.model_hash,
        &model.display_name,
        &tooltip,
        &contexts,
        true,
        default_effort,
    );
    let legacy_slugs = variants
        .iter()
        .filter_map(|variant| variant.legacy_slug.clone())
        .collect();
    AvailableModel {
        name: model.model_hash.clone(),
        default_on: true,
        supports_agent: Some(true),
        degradation_status: Some(0),
        tooltip_data: Some(tooltip.clone()),
        supports_thinking: Some(true),
        supports_images: Some(true),
        supports_max_mode: Some(true),
        client_display_name: Some(model.display_name.clone()),
        server_model_name: Some(model.model_hash.clone()),
        supports_non_max_mode: Some(true),
        tooltip_data_for_max_mode: Some(tooltip),
        is_recommended_for_background_composer: Some(false),
        supports_plan_mode: Some(true),
        inputbox_short_model_name: Some(model.display_name.clone()),
        supports_sandboxing: Some(true),
        supports_cmd_k: Some(false),
        parameter_definitions: model_parameters(&contexts, true),
        variants,
        legacy_slugs,
        named_model_section_index: Some(1),
        vendor_name: Some("cursor".into()),
        vendor: Some(AvailableModelVendor {
            id: 6,
            display_name: "Cursor".into(),
        }),
        model_picker_badges: vec![ModelPickerBadge {
            label: model
                .group_name
                .clone()
                .unwrap_or_else(|| provider_host(&model.base_url)),
            variant: 1,
            dismiss_on_selection: false,
        }],
    }
}

/// 徽章回退标签:base_url 的主机名。入库时已校验为带主机的 HTTP(S) URL,
/// 解析失败仅是理论分支,此时原样返回 base_url。
fn provider_host(base_url: &str) -> String {
    reqwest::Url::parse(base_url.trim())
        .ok()
        .and_then(|url| url.host_str().map(str::to_lowercase))
        .unwrap_or_else(|| base_url.trim().into())
}

fn model_parameters(
    contexts: &[(String, String)],
    thinking: bool,
) -> Vec<ModelParameterDefinition> {
    let mut parameters = vec![ModelParameterDefinition {
        id: "context".into(),
        name: "Context".into(),
        markdown_tooltip: Some("Context size used to trigger conversation compaction.".into()),
        parameter_type: Some(ModelParameterType {
            boolean_parameter: None,
            enum_parameter: Some(EnumParameter {
                values: contexts
                    .iter()
                    .map(|(value, display_name)| EnumParameterValue {
                        value: value.clone(),
                        display_name: Some(display_name.clone()),
                    })
                    .collect(),
            }),
        }),
        is_cycleable_by_hotkey: Some(false),
    }];
    if thinking {
        parameters.push(ModelParameterDefinition {
            id: "reasoning".into(),
            name: "Effort".into(),
            markdown_tooltip: Some("Effort the model uses to generate its response.".into()),
            parameter_type: Some(ModelParameterType {
                boolean_parameter: None,
                enum_parameter: Some(EnumParameter {
                    values: EFFORTS
                        .into_iter()
                        .map(|(value, display_name)| EnumParameterValue {
                            value: value.into(),
                            display_name: Some(display_name.into()),
                        })
                        .collect(),
                }),
            }),
            is_cycleable_by_hotkey: Some(true),
        });
    }
    parameters.push(ModelParameterDefinition {
        id: "fast".into(),
        name: "Fast".into(),
        markdown_tooltip: Some("Significantly faster but consumes more usage".into()),
        parameter_type: Some(ModelParameterType {
            boolean_parameter: Some(BooleanParameter {
                values: vec![
                    BooleanParameterValue {
                        value: "false".into(),
                        display_name: None,
                        increases_model_cost: None,
                    },
                    BooleanParameterValue {
                        value: "true".into(),
                        display_name: Some("Fast".into()),
                        increases_model_cost: Some(true),
                    },
                ],
            }),
            enum_parameter: None,
        }),
        is_cycleable_by_hotkey: Some(false),
    });
    parameters
}

fn catalog_default_effort(model: &ModelConfig) -> &'static str {
    let configured = configured_effort(model).map(str::trim);
    EFFORTS
        .iter()
        .find_map(|(value, _)| (configured == Some(*value)).then_some(*value))
        .unwrap_or("high")
}

fn model_variants(
    name: &str,
    display_name: &str,
    tooltip: &TooltipData,
    contexts: &[(String, String)],
    thinking: bool,
    default_effort: &str,
) -> Vec<ModelVariant> {
    // 非思考模型没有 Effort 轴,变体网格只剩 Context × Fast。
    let efforts: &[Option<(&str, &str)>] = if thinking {
        &[
            Some(EFFORTS[0]),
            Some(EFFORTS[1]),
            Some(EFFORTS[2]),
            Some(EFFORTS[3]),
            Some(EFFORTS[4]),
        ]
    } else {
        &[None]
    };
    let mut variants = Vec::with_capacity(contexts.len() * efforts.len() * 2);
    for (context, context_name) in contexts {
        for effort in efforts {
            for fast in [false, true] {
                let mut variant = model_variant(
                    name,
                    display_name,
                    tooltip,
                    context,
                    context_name,
                    *effort,
                    fast,
                );
                let is_default = context == DEFAULT_CONTEXT
                    && !fast
                    && effort.is_none_or(|(effort, _)| effort == default_effort);
                variant.is_default_max_config = is_default.then_some(true);
                variant.is_default_non_max_config = is_default.then_some(true);
                variants.push(variant);
            }
        }
    }
    variants
}

fn model_variant(
    name: &str,
    display_name: &str,
    tooltip: &TooltipData,
    context: &str,
    context_name: &str,
    effort: Option<(&str, &str)>,
    fast: bool,
) -> ModelVariant {
    let mut suffix = Vec::with_capacity(3);
    if context != DEFAULT_CONTEXT {
        suffix.push(context_name);
    }
    if let Some((_, effort_name)) = effort {
        suffix.push(effort_name);
    }
    if fast {
        suffix.push("Fast");
    }
    let suffix = suffix.join(" ");
    let display_name = if suffix.is_empty() {
        display_name.to_owned()
    } else {
        format!(
            "{display_name} <span style=\"color: var(--cursor-text-tertiary);\">{suffix}</span>"
        )
    };
    let mut parameter_values = vec![ModelParameterValue {
        id: "context".into(),
        value: context.into(),
    }];
    if let Some((effort, _)) = effort {
        parameter_values.push(ModelParameterValue {
            id: "reasoning".into(),
            value: effort.into(),
        });
    }
    parameter_values.push(ModelParameterValue {
        id: "fast".into(),
        value: fast.to_string(),
    });
    ModelVariant {
        parameter_values,
        display_name: display_name.clone(),
        is_max_mode: false,
        is_default_max_config: None,
        is_default_non_max_config: None,
        tooltip_data: Some(tooltip.clone()),
        display_name_outside_picker: Some(display_name),
        variant_string_representation: Some(match effort {
            Some((effort, _)) => {
                format!("{name}[context={context},reasoning={effort},fast={fast}]")
            }
            None => format!("{name}[context={context},fast={fast}]"),
        }),
        legacy_slug: Some(format!(
            "{name}-{context}{}{}",
            effort
                .map(|(effort, _)| format!("-{effort}"))
                .unwrap_or_default(),
            if fast { "-fast" } else { "" }
        )),
    }
}

fn model_tooltip(model: &ModelConfig) -> TooltipData {
    TooltipData {
        markdown_content: Some(model.tooltip_data.clone()),
    }
}

fn cli_local_model_credentials() -> agent::model_details::Credentials {
    agent::model_details::Credentials::ApiKeyCredentials(agent::ApiKeyCredentials {
        api_key: CLI_LOCAL_MODEL_API_KEY.into(),
        base_url: None,
    })
}

fn usable_model(model: &ModelConfig) -> agent::ModelDetails {
    agent::ModelDetails {
        model_id: model.model_hash.clone(),
        display_model_id: model.model_hash.clone(),
        display_name: model.display_name.clone(),
        display_name_short: model.display_name.clone(),
        thinking_details: Some(agent::ThinkingDetails::default()),
        credentials: Some(cli_local_model_credentials()),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ModelType, OPENAI_CHAT_ENDPOINT};

    fn model() -> ModelConfig {
        ModelConfig {
            model_hash: "local-model-hash".into(),
            sort_order: 0,
            display_name: "Local Model".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: "https://provider.example/v1/chat/completions".into(),
            use_full_url: true,
            api_key: "provider-secret".into(),
            tooltip_data: "Local Model".into(),
            model_id: "upstream-model".into(),
            reasoning_effort: None,
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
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
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }

    fn default_reasoning(catalog: &AvailableModel) -> &str {
        catalog
            .variants
            .iter()
            .find(|variant| variant.is_default_non_max_config == Some(true))
            .and_then(|variant| {
                variant
                    .parameter_values
                    .iter()
                    .find(|parameter| parameter.id == "reasoning")
            })
            .map(|parameter| parameter.value.as_str())
            .expect("catalog default reasoning")
    }

    #[test]
    fn catalog_default_uses_each_models_configured_effort() {
        for model_type in [ModelType::OpenAi, ModelType::Anthropic] {
            for (effort, _) in EFFORTS {
                let mut model = model();
                model.model_type = model_type;
                model.reasoning_effort = Some(if model_type == ModelType::OpenAi {
                    effort.into()
                } else {
                    "low".into()
                });
                model.anthropic_thinking_effort = Some(if model_type == ModelType::Anthropic {
                    effort.into()
                } else {
                    "low".into()
                });
                let catalog = available_model(&model);
                let defaults = catalog
                    .variants
                    .iter()
                    .filter(|variant| variant.is_default_non_max_config == Some(true))
                    .collect::<Vec<_>>();
                assert_eq!(defaults.len(), 1);
                assert_eq!(defaults[0].is_default_max_config, Some(true));
                assert_eq!(
                    default_reasoning(&catalog),
                    effort,
                    "catalog default must match configured {effort} ({model_type:?})"
                );
                assert_eq!(catalog.name, model.model_hash);
                assert_eq!(catalog.variants.len(), CONTEXTS.len() * EFFORTS.len() * 2);
            }
        }
    }

    #[test]
    fn invalid_configured_effort_falls_back_to_high() {
        let mut model = model();
        model.reasoning_effort = Some("not-a-real-effort".into());
        assert_eq!(default_reasoning(&available_model(&model)), "high");
    }

    #[test]
    fn unconfigured_effort_keeps_high_as_the_catalog_default() {
        assert_eq!(default_reasoning(&available_model(&model())), "high");
    }

    #[test]
    fn get_default_model_prefers_last_used_over_sort_order() {
        let mut xhigh = model();
        xhigh.model_hash = "xhigh-model".into();
        xhigh.sort_order = 1;
        xhigh.reasoning_effort = Some("xhigh".into());
        let mut high = model();
        high.model_hash = "high-model".into();
        high.sort_order = 2;
        high.reasoning_effort = Some("high".into());
        let models = vec![xhigh, high];
        assert_eq!(default_model_id(&models, Some("high-model")), "high-model");
        assert_eq!(
            default_model_response(&models, Some("high-model")).model,
            "high-model"
        );
    }

    #[test]
    fn get_default_model_skips_aggressive_sort_first_without_preference() {
        let mut xhigh = model();
        xhigh.model_hash = "xhigh-model".into();
        xhigh.sort_order = 1;
        xhigh.reasoning_effort = Some("xhigh".into());
        let mut high = model();
        high.model_hash = "high-model".into();
        high.sort_order = 2;
        high.reasoning_effort = Some("high".into());
        let models = vec![xhigh.clone(), high];
        assert_eq!(default_model_id(&models, None), "high-model");
        assert_eq!(
            default_model_details(&models, None).unwrap().model_id,
            "high-model"
        );
        assert_eq!(default_model_id(&[xhigh], None), "xhigh-model");
    }

    #[test]
    fn cli_model_details_use_local_routing_credentials() {
        let details = usable_model(&model());
        assert_eq!(details.model_id, "local-model-hash");
        assert_eq!(details.display_name, "Local Model");
        let agent::model_details::Credentials::ApiKeyCredentials(credentials) =
            details.credentials.expect("API credentials")
        else {
            panic!("expected API key credentials");
        };
        assert_eq!(credentials.api_key, CLI_LOCAL_MODEL_API_KEY);
        assert_eq!(credentials.base_url, None);
        assert_ne!(credentials.api_key, "provider-secret");
    }

    #[test]
    fn cli_default_responses_use_the_local_model_hash() {
        let models = vec![model()];
        let details = default_model_details(&models, None).expect("default model");
        assert_eq!(details.model_id, "local-model-hash");

        let response = default_model_response(&models, None);
        assert_eq!(response.model, "local-model-hash");
        assert_eq!(response.thinking_model, "local-model-hash");

        let nudge = default_model_nudge_response(&models);
        assert_eq!(
            nudge.models_with_no_default_switch,
            vec!["local-model-hash"]
        );
    }
}
