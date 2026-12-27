//! Defines the provider interface and exports provider implementations.
mod anthropic;
mod attempt;
mod event;
mod normalize;
mod openai_chat;
mod openai_responses;
mod recorder;
mod request_template;
mod router;

use std::pin::Pin;

use futures_util::Stream;
use tokio_util::sync::CancellationToken;

use crate::{model::ModelInvocation, Result};

pub use anthropic::AnthropicProvider;
pub use event::*;
pub use openai_chat::OpenAiChatProvider;
pub use openai_responses::OpenAiResponsesProvider;
pub use recorder::CallRecorder;
pub(crate) use recorder::CancelOnDrop;
pub(crate) use router::custom_headers;

pub(crate) fn native_usage(
    kind: crate::model::ProviderType,
    value: &serde_json::Value,
) -> crate::model::Usage {
    match kind {
        crate::model::ProviderType::OpenAiChat => openai_chat::openai_usage(value),
        crate::model::ProviderType::OpenAiResponses => openai_responses::responses_usage(value),
        crate::model::ProviderType::Anthropic => anthropic::anthropic_usage(value),
    }
}
pub use router::{build as build_provider, ProviderRouter};

pub type ProviderStream = Pin<Box<dyn Stream<Item = Result<ModelEvent>> + Send>>;

pub trait Provider: Send + Sync {
    fn stream(
        &self,
        invocation: ModelInvocation,
        cancellation: CancellationToken,
    ) -> ProviderStream;
}

fn map_sse_error(
    label: &str,
    error: eventsource_stream::EventStreamError<crate::Error>,
) -> crate::Error {
    match error {
        eventsource_stream::EventStreamError::Transport(error) => error,
        eventsource_stream::EventStreamError::Utf8(error) => {
            crate::Error::Protocol(format!("{label} SSE UTF-8 error: {error}"))
        }
        eventsource_stream::EventStreamError::Parser(error) => {
            crate::Error::Protocol(format!("{label} SSE parse error: {error}"))
        }
    }
}

fn provider_event_error(label: &str, value: &serde_json::Value) -> Option<crate::Error> {
    let kind = value.get("type").and_then(serde_json::Value::as_str);
    let direct_error = value.get("error").filter(|error| !error.is_null());
    if !matches!(kind, Some("error" | "response.failed")) && direct_error.is_none() {
        return None;
    }

    let error = provider_error_payload(value);
    let message = error
        .get("message")
        .and_then(serde_json::Value::as_str)
        .or_else(|| error.as_str())
        .or_else(|| value.get("message").and_then(serde_json::Value::as_str))
        .unwrap_or("provider returned an error event without a message");
    let detail = serde_json::json!({
        "message": message,
        "code": error.get("code"),
        "type": error.get("type"),
    });
    Some(crate::Error::ProviderResponse {
        message: format!("{label} error: {detail}"),
        kind: classify_provider_error(None, value),
        retryable: retryable_provider_response(None, value),
        retry_after: None,
    })
}

fn provider_error_payload(value: &serde_json::Value) -> &serde_json::Value {
    value
        .pointer("/response/error")
        .filter(|error| !error.is_null())
        .or_else(|| value.get("error").filter(|error| !error.is_null()))
        .unwrap_or(value)
}

pub(super) fn classify_provider_error(
    status: Option<reqwest::StatusCode>,
    value: &serde_json::Value,
) -> crate::error::ProviderErrorKind {
    use crate::error::ProviderErrorKind;

    let error = provider_error_payload(value);
    let identities = ["code", "type"].map(|key| error.get(key).and_then(serde_json::Value::as_str));
    for identity in identities.iter().flatten() {
        match *identity {
            "context_length_exceeded" | "prompt_too_long" | "request_too_large" => {
                return ProviderErrorKind::InputTokenLimit;
            }
            "max_output_tokens" | "output_token_limit" => {
                return ProviderErrorKind::OutputTokenLimit;
            }
            "rate_limit_error" | "rate_limit_exceeded" => {
                return ProviderErrorKind::RateLimit;
            }
            "authentication_error" | "invalid_api_key" => {
                return ProviderErrorKind::Authentication;
            }
            "permission_error" => {
                return ProviderErrorKind::Permission;
            }
            "overloaded_error" | "service_unavailable" => {
                return ProviderErrorKind::Overloaded;
            }
            "content_policy_violation" | "content_filter" => {
                return ProviderErrorKind::ContentFilter;
            }
            _ => {}
        }
    }
    if let Some(status) = status {
        match status.as_u16() {
            401 => return ProviderErrorKind::Authentication,
            403 => return ProviderErrorKind::Permission,
            413 => return ProviderErrorKind::InputTokenLimit,
            429 => return ProviderErrorKind::RateLimit,
            503 | 529 => return ProviderErrorKind::Overloaded,
            408 | 425 | 500 | 502 | 504 => return ProviderErrorKind::Transient,
            _ => {}
        }
    }
    if identities.iter().flatten().any(|identity| {
        matches!(
            *identity,
            "server_error"
                | "api_error"
                | "internal_error"
                | "upstream_error"
                | "upstream_stream_read_error"
                | "stream_error"
                | "timeout"
                | "bad_gateway"
                | "gateway_timeout"
        )
    }) {
        return ProviderErrorKind::Transient;
    }
    ProviderErrorKind::Unknown
}

fn retryable_provider_response(
    status: Option<reqwest::StatusCode>,
    value: &serde_json::Value,
) -> bool {
    if status.is_some_and(|status| {
        !matches!(
            status.as_u16(),
            408 | 425 | 429 | 500 | 502 | 503 | 504 | 529
        )
    }) {
        return false;
    }
    let error = provider_error_payload(value);
    let identities = ["code", "type"].map(|key| error.get(key).and_then(serde_json::Value::as_str));
    if identities.iter().flatten().any(|identity| {
        matches!(
            *identity,
            "authentication_error"
                | "permission_error"
                | "invalid_request_error"
                | "not_found_error"
                | "request_too_large"
                | "invalid_api_key"
                | "invalid_json_schema"
                | "context_length_exceeded"
                | "insufficient_quota"
                | "billing_hard_limit_reached"
                | "model_not_found"
                | "unsupported_parameter"
                | "invalid_parameter"
                | "invalid_value"
                | "content_policy_violation"
        )
    }) {
        return false;
    }
    status.is_some_and(|status| {
        matches!(
            status.as_u16(),
            408 | 425 | 429 | 500 | 502 | 503 | 504 | 529
        )
    }) || identities.iter().flatten().any(|identity| {
        matches!(
            *identity,
            "rate_limit_error"
                | "rate_limit_exceeded"
                | "server_error"
                | "api_error"
                | "overloaded_error"
                | "internal_error"
                | "upstream_error"
                | "upstream_stream_read_error"
                | "stream_error"
                | "service_unavailable"
                | "timeout"
                | "bad_gateway"
                | "gateway_timeout"
        )
    })
}

fn merge_extra_params(body: &mut serde_json::Value, extra: &serde_json::Value) -> Result<()> {
    let extra = extra
        .as_object()
        .ok_or_else(|| crate::Error::Config("model extra params must be an object".into()))?;
    let body = body
        .as_object_mut()
        .ok_or_else(|| crate::Error::Provider("provider request body must be an object".into()))?;
    for (name, value) in extra {
        if matches!(
            name.as_str(),
            "model"
                | "stream"
                | "messages"
                | "input"
                | "tools"
                | "system"
                | "instructions"
                | "prompt_cache_key"
        ) {
            return Err(crate::Error::Config(format!(
                "model extra params cannot replace {name}"
            )));
        }
        body.insert(name.clone(), value.clone());
    }
    Ok(())
}

const OPENAI_PROMPT_CACHE_KEY_MAX_LEN: usize = 64;

fn resolve_openai_prompt_cache_key(cache_key: Option<&str>, conversation_id: &str) -> String {
    let raw = cache_key
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            let id = conversation_id.trim();
            (!id.is_empty()).then(|| format!("cursor-byok:{id}"))
        })
        .unwrap_or_else(|| "cursor-byok".into());
    if raw.len() <= OPENAI_PROMPT_CACHE_KEY_MAX_LEN {
        return raw;
    }
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(raw.as_bytes());
    let mut hashed = String::with_capacity(OPENAI_PROMPT_CACHE_KEY_MAX_LEN);
    hashed.push_str("cursor-byok:");
    for byte in &digest[..26] {
        use std::fmt::Write as _;
        let _ = write!(hashed, "{byte:02x}");
    }
    hashed
}

fn apply_openai_prompt_cache_key(
    body: &mut serde_json::Value,
    model_id: &str,
    cache_key: Option<&str>,
    conversation_id: &str,
) -> Result<()> {
    if !model_id.to_ascii_lowercase().contains("gpt") {
        return Ok(());
    }
    body.as_object_mut()
        .ok_or_else(|| crate::Error::Provider("provider request body must be an object".into()))?
        .insert(
            "prompt_cache_key".into(),
            serde_json::Value::String(resolve_openai_prompt_cache_key(cache_key, conversation_id)),
        );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_transport_errors_are_not_relabelled_as_parse_errors() {
        let error = map_sse_error(
            "test provider",
            eventsource_stream::EventStreamError::Transport(crate::Error::Provider(
                "connection closed".into(),
            )),
        );

        let crate::Error::Provider(message) = error else {
            panic!("transport error category must be preserved");
        };
        assert_eq!(message, "connection closed");
    }

    #[test]
    fn provider_error_events_extract_flat_and_nested_messages() {
        assert_provider_error(
            "OpenAI Responses",
            serde_json::json!({
                "type": "error",
                "message": "Internal error during token generation"
            }),
            "Internal error during token generation",
        );
        assert_provider_error(
            "OpenAI Chat",
            serde_json::json!({
                "error": {"message": "quota exceeded", "type": "server_error"}
            }),
            "quota exceeded",
        );
        assert_provider_error(
            "Anthropic",
            serde_json::json!({
                "type": "error",
                "error": {"type": "overloaded_error", "message": "Overloaded"}
            }),
            "Overloaded",
        );
        assert_provider_error(
            "OpenAI Responses",
            serde_json::json!({
                "type": "response.failed",
                "response": {"error": {"message": "generation failed"}}
            }),
            "generation failed",
        );
    }

    #[test]
    fn provider_error_events_preserve_codes_and_types() {
        for value in [
            serde_json::json!({"type": "error", "error": {
                "type": "authentication_error", "message": "key rejected"
            }}),
            serde_json::json!({"type": "error", "code": "invalid_json_schema", "message": "schema rejected"}),
            serde_json::json!({"type": "response.failed", "response": {"error": {
                "code": "insufficient_quota", "message": "quota exhausted"
            }}}),
        ] {
            let error = provider_event_error("test", &value).unwrap();
            let message = error.to_string();
            let expected = value
                .pointer("/error/type")
                .or_else(|| value.get("code"))
                .or_else(|| value.pointer("/response/error/code"))
                .unwrap()
                .as_str()
                .unwrap();
            assert!(
                message.contains(expected),
                "structured identity was lost: {message}"
            );
        }
    }

    #[test]
    fn failed_response_does_not_copy_response_history_into_the_error() {
        let value = serde_json::json!({
            "type": "response.failed",
            "response": {
                "instructions": "private instructions",
                "output": [{"text": "private history"}],
                "error": {"code": "server_error", "message": "generation failed"}
            }
        });
        let error = provider_event_error("test", &value).unwrap();
        assert!(error.is_retryable());
        let message = error.to_string();
        assert!(message.contains("generation failed"));
        assert!(!message.contains("private"));
    }

    #[test]
    fn permanent_provider_identities_override_transient_status_and_type() {
        for identity in [
            "authentication_error",
            "invalid_request_error",
            "invalid_json_schema",
            "insufficient_quota",
            "context_length_exceeded",
        ] {
            let value = serde_json::json!({"error": {"code": identity, "type": "server_error", "message": "failed"}});
            assert!(
                !retryable_provider_response(Some(reqwest::StatusCode::TOO_MANY_REQUESTS), &value),
                "{identity}"
            );
            assert!(
                !provider_event_error("test", &value).unwrap().is_retryable(),
                "{identity}"
            );
        }
    }

    #[test]
    fn temporary_provider_errors_retry_but_unknown_errors_are_terminal() {
        for identity in [
            "rate_limit_error",
            "rate_limit_exceeded",
            "server_error",
            "overloaded_error",
            "api_error",
            "upstream_error",
            "upstream_stream_read_error",
            "stream_error",
            "service_unavailable",
            "timeout",
            "bad_gateway",
            "gateway_timeout",
        ] {
            let value = serde_json::json!({"type": "error", "error": {"type": identity, "message": "retry later"}});
            assert!(
                provider_event_error("test", &value).unwrap().is_retryable(),
                "{identity}"
            );
        }
        let stream_interrupted = serde_json::json!({
            "type": "error",
            "code": "upstream_stream_read_error",
            "message": "Upstream response stream was interrupted"
        });
        assert!(
            provider_event_error("OpenAI Responses", &stream_interrupted)
                .unwrap()
                .is_retryable()
        );
        for status in [408, 425, 429, 500, 502, 503, 504, 529] {
            assert!(retryable_provider_response(
                Some(reqwest::StatusCode::from_u16(status).unwrap()),
                &serde_json::Value::Null
            ));
        }
        for status in [400, 401, 403, 404, 413, 422, 501, 505] {
            assert!(!retryable_provider_response(
                Some(reqwest::StatusCode::from_u16(status).unwrap()),
                &serde_json::json!({"error":{"type":"server_error"}})
            ));
        }
        assert!(!provider_event_error(
            "test",
            &serde_json::json!({"type":"error", "message":"unknown"})
        )
        .unwrap()
        .is_retryable());
    }

    #[test]
    fn successful_provider_events_are_not_errors() {
        assert!(provider_event_error(
            "OpenAI Responses",
            &serde_json::json!({"type": "response.completed", "error": null})
        )
        .is_none());
    }

    #[test]
    fn classifies_provider_error_kinds_from_status_and_payload() {
        use crate::error::ProviderErrorKind;

        assert_eq!(
            classify_provider_error(
                Some(reqwest::StatusCode::TOO_MANY_REQUESTS),
                &serde_json::json!({"error": {"type": "rate_limit_error", "message": "limit"}}),
            ),
            ProviderErrorKind::RateLimit
        );
        assert_eq!(
            classify_provider_error(
                Some(reqwest::StatusCode::SERVICE_UNAVAILABLE),
                &serde_json::json!({"error": {"type": "api_error", "message": "down"}}),
            ),
            ProviderErrorKind::Overloaded
        );
        assert_eq!(
            classify_provider_error(
                None,
                &serde_json::json!({"type": "error", "code": "upstream_stream_read_error"}),
            ),
            ProviderErrorKind::Transient
        );
        assert_eq!(
            classify_provider_error(
                Some(reqwest::StatusCode::BAD_REQUEST),
                &serde_json::json!({"error": {"code": "context_length_exceeded"}}),
            ),
            ProviderErrorKind::InputTokenLimit
        );
        assert_eq!(
            classify_provider_error(
                Some(reqwest::StatusCode::UNAUTHORIZED),
                &serde_json::Value::Null
            ),
            ProviderErrorKind::Authentication
        );
        assert_eq!(
            classify_provider_error(
                Some(reqwest::StatusCode::FORBIDDEN),
                &serde_json::Value::Null
            ),
            ProviderErrorKind::Permission
        );
        assert_eq!(
            classify_provider_error(
                Some(reqwest::StatusCode::BAD_REQUEST),
                &serde_json::json!({"error": {"code": "content_policy_violation"}}),
            ),
            ProviderErrorKind::ContentFilter
        );
    }

    fn assert_provider_error(label: &str, value: serde_json::Value, expected: &str) {
        let Some(crate::Error::ProviderResponse { message, .. }) =
            provider_event_error(label, &value)
        else {
            panic!("expected provider error");
        };
        assert!(message.starts_with(label));
        assert!(message.contains(expected), "{message}");
    }

    #[test]
    fn openai_prompt_cache_key_isolates_conversations_and_bounds_length() {
        let mut body = serde_json::json!({});
        apply_openai_prompt_cache_key(&mut body, "gpt-6.3-astra", None, "conv-a").unwrap();
        assert_eq!(body["prompt_cache_key"], "cursor-byok:conv-a");

        apply_openai_prompt_cache_key(&mut body, "gpt-6.3-astra", Some("explicit-key"), "conv-a")
            .unwrap();
        assert_eq!(body["prompt_cache_key"], "explicit-key");

        let mut a1 = serde_json::json!({});
        let mut a2 = serde_json::json!({});
        let mut b = serde_json::json!({});
        apply_openai_prompt_cache_key(
            &mut a1,
            "gpt-5.4",
            None,
            "03f672bc-2075-4919-a081-e90f0a0c471e",
        )
        .unwrap();
        apply_openai_prompt_cache_key(
            &mut a2,
            "gpt-5.4",
            None,
            "03f672bc-2075-4919-a081-e90f0a0c471e",
        )
        .unwrap();
        apply_openai_prompt_cache_key(
            &mut b,
            "gpt-5.4",
            None,
            "d2911ef9-5399-4119-97a5-a29f4be0e9be",
        )
        .unwrap();
        assert_eq!(a1["prompt_cache_key"], a2["prompt_cache_key"]);
        assert_ne!(a1["prompt_cache_key"], b["prompt_cache_key"]);

        apply_openai_prompt_cache_key(&mut body, "gpt-6.3-astra", None, "").unwrap();
        assert_eq!(body["prompt_cache_key"], "cursor-byok");
        apply_openai_prompt_cache_key(&mut body, "gpt-6.3-astra", None, "   ").unwrap();
        assert_eq!(body["prompt_cache_key"], "cursor-byok");

        let long_id = "x".repeat(120);
        apply_openai_prompt_cache_key(&mut body, "gpt-6.3-astra", None, &long_id).unwrap();
        let bounded = body["prompt_cache_key"].as_str().unwrap();
        assert_eq!(bounded.len(), OPENAI_PROMPT_CACHE_KEY_MAX_LEN);
        assert!(bounded.starts_with("cursor-byok:"));

        let mut non_gpt = serde_json::json!({});
        apply_openai_prompt_cache_key(&mut non_gpt, "claude-opus", None, "conv-a").unwrap();
        assert!(non_gpt.get("prompt_cache_key").is_none());
    }
}
