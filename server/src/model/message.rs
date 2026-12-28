//! Defines message content parts, roles, and tool call/result payloads.
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::ToolImageReference;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ToolCallContent {
    pub index: usize,
    pub call_id: String,
    pub name: String,
    pub arguments: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ToolResultContent {
    pub call_id: String,
    pub name: String,
    pub content: String,
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<ToolImageReference>,
    #[serde(skip)]
    pub provider_parts: Vec<ContentPart>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProviderReplayState {
    pub provider_kind: String,
    pub value: Value,
}

/// Responses can send the same item in multiple partial snapshots.
/// Return only changes so an unchanged terminal snapshot is not replayed twice.
pub(crate) fn merge_reasoning_item<'a>(
    items: &'a mut Vec<Value>,
    item: &Value,
) -> Option<&'a Value> {
    let previous = item["id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .and_then(|id| items.iter().position(|v| v["id"] == id));
    let Some(index) = previous else {
        items.push(item.clone());
        return items.last();
    };
    let previous = &mut items[index];
    let mut changed = false;
    for (key, value) in item.as_object()? {
        if value.is_null()
            || (key == "encrypted_content" && value == "")
            || (matches!(key.as_str(), "summary" | "content")
                && value.as_array().is_some_and(Vec::is_empty)
                && previous[key]
                    .as_array()
                    .is_some_and(|items| !items.is_empty()))
        {
            continue;
        }
        if previous[key] != *value {
            previous[key] = value.clone();
            changed = true;
        }
    }
    changed.then_some(previous)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentPart {
    Text {
        text: String,
    },
    Image {
        mime_type: String,
        #[serde(with = "base64_bytes")]
        data: Vec<u8>,
    },
}

mod base64_bytes {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(data: &[u8], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&STANDARD.encode(data))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = String::deserialize(deserializer)?;
        STANDARD.decode(encoded).map_err(serde::de::Error::custom)
    }
}
