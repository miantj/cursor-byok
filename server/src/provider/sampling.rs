//! Apply model restrictions after saved extras and per-request overrides are merged.
use serde_json::Value;

pub(super) fn openai(body: &mut Value) {
    let model = body["model"].as_str().unwrap_or_default();
    let effort = body["reasoning_effort"]
        .as_str()
        .or_else(|| body.pointer("/reasoning/effort").and_then(Value::as_str));
    if (model == "gpt-5.4" || model.starts_with("gpt-5.4-")) && effort != Some("none") {
        if let Some(fields) = body.as_object_mut() {
            fields.remove("temperature");
            fields.remove("top_p");
        }
    }
}

pub(super) fn anthropic(body: &mut Value, version: Option<&str>) {
    let model = body["model"].as_str().unwrap_or_default();
    let thinking = matches!(
        body.pointer("/thinking/type").and_then(Value::as_str),
        Some("enabled" | "adaptive")
    );
    let modern = [
        "claude-opus-4-7",
        "claude-opus-4-8",
        "claude-mythos-preview",
        "claude-opus-5",
        "claude-sonnet-5",
    ]
    .iter()
    .any(|prefix| model.starts_with(prefix));
    let classic = [
        "claude-sonnet-4-6",
        "claude-opus-4-6",
        "claude-opus-4-5",
        "claude-haiku-4-5",
    ]
    .iter()
    .any(|prefix| model.starts_with(prefix));
    let Some(fields) = body.as_object_mut() else {
        return;
    };
    if version == Some("2026-10-21") {
        for key in ["temperature", "top_p", "top_k"] {
            fields.remove(key);
        }
        return;
    }
    if !modern && !classic {
        return;
    }
    let restricted = modern || thinking;
    fields.retain(|key, value| match key.as_str() {
        "temperature" if restricted => value.as_f64() == Some(1.0),
        "top_p" if modern => value.as_f64() == Some(0.99),
        "top_p" if thinking => value.as_f64().is_some_and(|v| (0.95..=1.0).contains(&v)),
        "temperature" | "top_p" => value.as_f64().is_some_and(|v| (0.0..=1.0).contains(&v)),
        "top_k" => !restricted && value.is_u64(),
        _ => true,
    });
    // These Claude models reject the pair even when both values are defaults.
    if fields.contains_key("temperature") {
        fields.remove("top_p");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn claude_keeps_only_compatible_sampling() {
        let mut body = json!({"model":"claude-sonnet-4-6", "thinking":{"type":"adaptive"}, "temperature":0.5, "top_p":0.96, "top_k":33});
        anthropic(&mut body, None);
        assert_eq!(body["top_p"], 0.96);
        assert!(body.get("temperature").is_none() && body.get("top_k").is_none());
        body["thinking"]["type"] = json!("disabled");
        body["temperature"] = json!(0.5);
        body["top_k"] = json!(33);
        anthropic(&mut body, None);
        assert_eq!(body["temperature"], 0.5);
        assert_eq!(body["top_k"], 33);
        assert!(body.get("top_p").is_none());
        anthropic(&mut body, Some("2026-10-21"));
        assert!(body.get("temperature").is_none() && body.get("top_k").is_none());
    }

    #[test]
    fn non_reasoning_gpt_keeps_sampling() {
        let mut body = json!({"model":"gpt-5.4", "reasoning":{"effort":"none"}, "temperature":0.5});
        openai(&mut body);
        assert_eq!(body["temperature"], 0.5);
    }
}
