//! Compiles rules, skills, MCP metadata, and environment context.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
};

use prost::Message;
use serde_json::Value;

use crate::{
    cursor::{
        protocol::proto::agent::v1 as pb, services::context_sync::RequestContextSynchronizer,
        tools::runtime::McpRoute,
    },
    model::{normalize_tool_name, ToolDefinition},
    store::BlobId,
    Error, Result,
};

pub async fn hydrate(
    request: &pb::AgentRunRequest,
    context_sync: &RequestContextSynchronizer,
) -> Result<pb::RequestContext> {
    let Some(action) = request.action.as_ref() else {
        return Ok(pb::RequestContext::default());
    };
    hydrate_action(
        action,
        request.conversation_id.as_deref().unwrap_or_default(),
        context_sync,
    )
    .await
}

pub(crate) async fn hydrate_action(
    action: &pb::ConversationAction,
    conversation_id: &str,
    context_sync: &RequestContextSynchronizer,
) -> Result<pb::RequestContext> {
    let mut context = action_request_context(action).cloned().unwrap_or_default();
    let Some(parts) = action.request_context_parts.as_ref() else {
        if matches!(
            action.action,
            Some(pb::conversation_action::Action::BackgroundTaskCompletionAction(_))
        ) {
            return context_sync.load(conversation_id).await;
        }
        return Ok(context);
    };

    if let Some(current) = context_sync
        .refresh_if_missing(parts, conversation_id)
        .await?
    {
        context.rules = current.rules;
        context.non_file_rules = current.non_file_rules;
        context.cloud_rule = current.cloud_rule;
        context.agent_skills = current.agent_skills;
        context.skill_options = current.skill_options;
        context.custom_subagents = current.custom_subagents;
        context.tools = current.tools;
        context.mcp_instructions = current.mcp_instructions;
        context.mcp_file_system_options = current.mcp_file_system_options;
        context.mcp_meta_tool_options = current.mcp_meta_tool_options;
        return Ok(context);
    }

    if let Some(part) = decode_part::<pb::RequestContextRulesPart>(
        "rules",
        &parts.rules_blob_id,
        parts.rules_byte_length,
        context_sync,
    )
    .await?
    {
        context.rules = part.rules;
        context.non_file_rules = part.non_file_rules;
        context.cloud_rule = part.cloud_rule;
    }
    if let Some(part) = decode_part::<pb::RequestContextSkillsPart>(
        "skills",
        &parts.skills_blob_id,
        parts.skills_byte_length,
        context_sync,
    )
    .await?
    {
        context.agent_skills = part.agent_skills;
        context.skill_options = part.skill_options;
    }
    if let Some(part) = decode_part::<pb::RequestContextSubagentsPart>(
        "subagents",
        &parts.subagents_blob_id,
        parts.subagents_byte_length,
        context_sync,
    )
    .await?
    {
        context.custom_subagents = part.custom_subagents;
    }
    if let Some(part) = decode_part::<pb::RequestContextMcpsPart>(
        "MCP",
        &parts.mcps_blob_id,
        parts.mcps_byte_length,
        context_sync,
    )
    .await?
    {
        context.tools = part.tools;
        context.mcp_instructions = part.mcp_instructions;
        context.mcp_file_system_options = part.mcp_file_system_options;
        context.mcp_meta_tool_options = part.mcp_meta_tool_options;
    }
    Ok(context)
}

async fn decode_part<T: Message + Default>(
    name: &str,
    raw_id: &[u8],
    expected_length: u32,
    context_sync: &RequestContextSynchronizer,
) -> Result<Option<T>> {
    if raw_id.is_empty() {
        if expected_length != 0 {
            return Err(Error::Protocol(format!(
                "{name} context has a byte length but no BlobID"
            )));
        }
        return Ok(None);
    }
    let id = BlobId::from_bytes(raw_id)?;
    let data = context_sync.get(&id).await?.ok_or_else(|| {
        Error::Protocol(format!(
            "{name} context Blob is missing: {}",
            id.to_base64()
        ))
    })?;
    if data.len() != expected_length as usize {
        return Err(Error::Protocol(format!(
            "{name} context Blob length mismatch: expected {expected_length}, got {}",
            data.len()
        )));
    }
    T::decode(data.as_slice())
        .map(Some)
        .map_err(|error| Error::Protocol(format!("invalid {name} context Blob: {error}")))
}

pub fn has_context_content(context: &pb::RequestContext) -> bool {
    !compile_context(context, "").is_empty()
}

/// 把本地 md 规则目录(rules 服务的存储)合并进请求上下文,
/// 使 BYOK 运行在 IDE 未携带这些规则时也能消费它们。
/// 与 IDE 已发规则按内容去重;读取失败只告警,不影响运行。
pub fn merge_local_rules(context: &mut pb::RequestContext, rules_dir: &Path) {
    let records = match crate::cursor::services::knowledge::RuleStore::open(rules_dir.into())
        .and_then(|store| store.list())
    {
        Ok(records) => records,
        Err(error) => {
            tracing::warn!(%error, "cannot read local rules; continuing without them");
            return;
        }
    };
    let existing = context
        .rules
        .iter()
        .chain(context.non_file_rules.iter())
        .map(|rule| rule.content.trim().to_owned())
        .chain(context.cloud_rule.iter().map(|rule| rule.trim().to_owned()))
        .collect::<HashSet<_>>();
    for record in records {
        if record.knowledge.trim().is_empty() || existing.contains(record.knowledge.trim()) {
            continue;
        }
        context.non_file_rules.push(pb::CursorRule {
            content: record.knowledge,
            ..Default::default()
        });
    }
}

fn action_request_context(action: &pb::ConversationAction) -> Option<&pb::RequestContext> {
    action
        .request_context_parts
        .as_ref()
        .and_then(|parts| parts.dynamic_context.as_ref())
        .or_else(|| match action.action.as_ref()? {
            pb::conversation_action::Action::UserMessageAction(action) => {
                action.request_context.as_ref()
            }
            pb::conversation_action::Action::ExecutePlanAction(action) => {
                action.request_context.as_ref()
            }
            pb::conversation_action::Action::ResumeAction(action) => {
                action.request_context.as_ref()
            }
            pb::conversation_action::Action::InjectContextAction(action) => {
                match action.payload.as_ref()? {
                    pb::inject_context_action::Payload::UserContext(context) => {
                        context.request_context.as_ref()
                    }
                    _ => None,
                }
            }
            _ => None,
        })
}

pub fn compile_context(context: &pb::RequestContext, today: &str) -> String {
    let mut sections = Vec::new();
    let mut transcripts = None;
    if let Some(env) = &context.env {
        let workspace = env
            .workspace_paths
            .first()
            .map(String::as_str)
            .unwrap_or("");
        let repo = context.git_repos.iter().find(|repo| repo.path == workspace);
        sections.push(format!(
            "<user_info>\nOS Version: {}\n\nShell: {}\n\nWorkspace Path: {}\n\nIs directory a git repo: {}\n\nTerminals folder: {}\n\nToday's date: {}\n\nNote: Prefer using absolute paths over relative paths as tool call args when possible.\n</user_info>",
            env.os_version,
            env.shell,
            workspace,
            repo.map(|repo| format!("Yes, at {}", repo.path)).unwrap_or_else(|| "No".into()),
            env.terminals_folder,
            today,
        ));
        if !env.agent_transcripts_folder.is_empty() {
            transcripts = Some(format!(
                "<agent_transcripts>\nAgent transcripts (past chats) live in {}. They have names like <uuid>.jsonl, cite parent chat transcripts to the user as [<title for chat <=6 words>\n](<uuid excluding .jsonl>). Don't discuss the folder structure.\n</agent_transcripts>",
                env.agent_transcripts_folder
            ));
        }
    }
    sections.extend(context.git_repos.iter().map(|repo| {
        format!(
            "<git_status>\nThis is the git status at the start of the conversation. Note that this status is a snapshot in time, and will not update during the conversation.\n\n\nGit repo: {}\n\n```\n{}\n```\n</git_status>",
            repo.path, repo.status
        )
    }));
    sections.extend(transcripts);
    let skill_contents = context
        .agent_skills
        .iter()
        .map(|skill| skill.content.as_str())
        .filter(|content| !content.is_empty())
        .collect::<HashSet<_>>();
    let mut rules = context
        .rules
        .iter()
        .chain(context.non_file_rules.iter())
        .filter(|rule| {
            !rule.content.trim().is_empty()
                && !is_skill_rule(rule)
                && !skill_contents.contains(rule.content.as_str())
        })
        .map(|rule| format!("<user_rule>\n{}\n</user_rule>", rule.content))
        .collect::<Vec<_>>();
    rules.extend(
        context
            .cloud_rule
            .iter()
            .map(|rule| format!("<user_rule>\n{rule}\n</user_rule>")),
    );
    if !rules.is_empty() {
        sections.push(format!("<rules>\n{}\n</rules>", rules.join("\n")));
    }
    let skills = context
        .agent_skills
        .iter()
        .filter(|skill| !skill.disable_model_invocation)
        .map(|skill| {
            format!(
                "<agent_skill fullPath=\"{}\">{}</agent_skill>",
                xml(&skill.full_path),
                xml(&skill.description),
            )
        })
        .collect::<Vec<_>>();
    if !skills.is_empty() {
        sections.push(format!(
            "<agent_skills>\n<available_skills>\n{}\n</available_skills>\n</agent_skills>",
            skills.join("\n")
        ));
    }
    let subagents = context
        .custom_subagents
        .iter()
        .map(|agent| {
            format!(
                "<subagent name=\"{}\">{}</subagent>",
                xml(&agent.name),
                agent.description
            )
        })
        .collect::<Vec<_>>();
    if !subagents.is_empty() {
        sections.push(format!(
            "<subagents>\n{}\n</subagents>",
            subagents.join("\n")
        ));
    }
    if let Some(options) = context
        .mcp_meta_tool_options
        .as_ref()
        .filter(|options| options.enabled)
    {
        let servers = options
            .mcp_descriptors
            .iter()
            .filter_map(compile_mcp_descriptor)
            .collect::<Vec<_>>();
        if !servers.is_empty() {
            sections.push(format!(
                "<mcp_meta_tools>\nThe following MCP tools are available. Inspect a tool's schema with GetMcpTools (or read its definition_path if present) before calling it with CallMcpTool. If a call returns an error, use it to correct the arguments or authentication and retry when appropriate.\n<mcp_meta_tool_servers>\n{}\n</mcp_meta_tool_servers>\n</mcp_meta_tools>",
                servers.join("\n")
            ));
        }
    }
    sections.join("\n\n")
}

fn compile_mcp_descriptor(server: &pb::McpDescriptor) -> Option<String> {
    if server.server_identifier.trim().is_empty() {
        return None;
    }
    let tools = server
        .tools
        .iter()
        .filter(|tool| !tool.tool_name.trim().is_empty())
        .map(|tool| {
            if let Some(path) = tool
                .definition_path
                .as_deref()
                .filter(|value| !value.trim().is_empty())
            {
                format!(
                    "<mcp_tool name=\"{}\">\n<definition_path>{}</definition_path>\n</mcp_tool>",
                    xml(&tool.tool_name),
                    xml(path)
                )
            } else {
                format!("<mcp_tool name=\"{}\"/>", xml(&tool.tool_name))
            }
        })
        .collect::<Vec<_>>();
    if tools.is_empty() {
        return None;
    }
    Some(format!(
        "<mcp_meta_tool_server name=\"{}\" identifier=\"{}\">\n<tools>\n{}\n</tools>\n</mcp_meta_tool_server>",
        xml(if server.server_name.trim().is_empty() {
            &server.server_identifier
        } else {
            &server.server_name
        }),
        xml(&server.server_identifier),
        tools.join("\n"),
    ))
}

pub fn meta_mcp_routes(context: &pb::RequestContext) -> HashMap<(String, String), McpRoute> {
    context
        .mcp_meta_tool_options
        .as_ref()
        .filter(|options| options.enabled)
        .into_iter()
        .flat_map(|options| &options.mcp_descriptors)
        .filter(|server| !server.server_identifier.trim().is_empty())
        .flat_map(|server| {
            server.tools.iter().filter_map(move |tool| {
                if tool.tool_name.trim().is_empty() {
                    return None;
                }
                let provider_identifier = if server.server_name.trim().is_empty() {
                    server.server_identifier.clone()
                } else {
                    server.server_name.clone()
                };
                Some((
                    (server.server_identifier.clone(), tool.tool_name.clone()),
                    McpRoute {
                        name: format!("{}-{}", server.server_identifier, tool.tool_name),
                        provider_identifier,
                        tool_name: tool.tool_name.clone(),
                        description: tool.description.clone().unwrap_or_default(),
                    },
                ))
            })
        })
        .collect()
}

fn is_skill_rule(rule: &pb::CursorRule) -> bool {
    Path::new(&rule.full_path)
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.eq_ignore_ascii_case("SKILL.md"))
}

pub fn selected_context(user: &pb::UserMessage) -> Option<String> {
    let selected = user.selected_context.as_ref()?;
    let mut sections = selected.extra_context.clone();
    sections.extend(
        selected
            .files
            .iter()
            .map(|file| format!("<file path=\"{}\">\n{}\n</file>", file.path, file.content)),
    );
    sections.extend(
        selected
            .code_selections
            .iter()
            .map(|value| format!("<code path=\"{}\">\n{}\n</code>", value.path, value.content)),
    );
    sections.extend(selected.terminals.iter().map(|value| {
        format!(
            "<terminal title=\"{}\">\n{}\n</terminal>",
            value.title.as_deref().unwrap_or_default(),
            value.content
        )
    }));
    sections.extend(selected.terminal_selections.iter().map(|value| {
        format!(
            "<terminal_selection title=\"{}\">\n{}\n</terminal_selection>",
            value.title.as_deref().unwrap_or_default(),
            value.content
        )
    }));
    sections.extend(selected.cursor_rules.iter().filter_map(|value| {
        value.rule.as_ref().map(|rule| {
            format!(
                "<rule path=\"{}\">\n{}\n</rule>",
                rule.full_path, rule.content
            )
        })
    }));
    sections.extend(selected.cursor_commands.iter().map(|value| {
        format!(
            "<command name=\"{}\">\n{}\n</command>",
            value.name, value.content
        )
    }));
    sections.extend(selected.selected_skills.iter().map(|value| {
        format!(
            "<skill path=\"{}\">\n{}\n{}\n</skill>",
            value.full_path, value.description, value.content
        )
    }));
    sections.extend(selected.external_links.iter().map(|value| {
        format!(
            "External link: {}{}",
            value.url,
            value
                .pdf_content
                .as_deref()
                .map(|content| format!("\n{content}"))
                .unwrap_or_default()
        )
    }));
    Some(sections.join("\n\n"))
}

pub fn dynamic_mcp(
    request: &pb::AgentRunRequest,
    context: &pb::RequestContext,
) -> Result<BTreeMap<String, (pb::McpToolDefinition, ToolDefinition)>> {
    let meta_tools = MetaMcpToolIndex::from_context(context);
    let direct = request
        .mcp_tools
        .iter()
        .flat_map(|tools| tools.mcp_tools.iter());
    let contextual = context.tools.iter();
    let mut output = BTreeMap::new();
    for wire in direct.chain(contextual) {
        if wire.name.is_empty() {
            return Err(Error::Protocol(
                "MCP tool definition is missing name".into(),
            ));
        }
        let name = normalize_tool_name(&wire.name);
        if meta_tools.contains(wire, &name) {
            continue;
        }
        let parameters = match wire.input_schema_json.as_deref() {
            Some(json) if !json.trim().is_empty() => serde_json::from_str(json)?,
            _ => prost_value(wire.input_schema.as_ref().ok_or_else(|| {
                Error::Protocol(format!("MCP tool {} is missing input schema", wire.name))
            })?),
        };
        let parameters = normalize_mcp_parameters(&wire.name, parameters)?;
        let definition = ToolDefinition {
            name: name.clone(),
            description: wire.description.clone(),
            parameters,
        };
        if output
            .insert(name.clone(), (wire.clone(), definition))
            .is_some()
        {
            return Err(Error::Protocol(format!(
                "duplicate MCP tool name after normalization: {name}"
            )));
        }
    }
    Ok(output)
}

#[derive(Default)]
struct MetaMcpToolIndex<'a> {
    normalized_names: HashSet<String>,
    provider_tools: HashSet<(&'a str, &'a str)>,
}

impl<'a> MetaMcpToolIndex<'a> {
    fn from_context(context: &'a pb::RequestContext) -> Self {
        let Some(options) = context
            .mcp_meta_tool_options
            .as_ref()
            .filter(|options| options.enabled)
        else {
            return Self::default();
        };
        let mut index = Self::default();
        for server in &options.mcp_descriptors {
            if server.server_identifier.trim().is_empty() {
                continue;
            }
            for tool in &server.tools {
                if tool.tool_name.trim().is_empty() {
                    continue;
                }
                index.normalized_names.insert(normalize_tool_name(&format!(
                    "{}-{}",
                    server.server_identifier, tool.tool_name
                )));
                index
                    .provider_tools
                    .insert((&server.server_identifier, &tool.tool_name));
                if !server.server_name.trim().is_empty() {
                    index
                        .provider_tools
                        .insert((&server.server_name, &tool.tool_name));
                }
            }
        }
        index
    }

    fn contains(&self, wire: &pb::McpToolDefinition, normalized_name: &str) -> bool {
        if self.normalized_names.contains(normalized_name) {
            return true;
        }
        !self.provider_tools.is_empty()
            && !wire.provider_identifier.is_empty()
            && !wire.tool_name.is_empty()
            && self
                .provider_tools
                .contains(&(wire.provider_identifier.as_str(), wire.tool_name.as_str()))
    }
}

fn normalize_mcp_parameters(tool_name: &str, mut parameters: Value) -> Result<Value> {
    let schema = parameters
        .as_object_mut()
        .ok_or_else(|| invalid_mcp_parameters(tool_name))?;
    match schema.get("type") {
        Some(Value::String(schema_type)) if schema_type == "object" => return Ok(parameters),
        Some(_) => return Err(invalid_mcp_parameters(tool_name)),
        None => {}
    }
    let object_only_union = ["anyOf", "oneOf"].into_iter().any(|keyword| {
        schema
            .get(keyword)
            .and_then(Value::as_array)
            .is_some_and(|branches| {
                !branches.is_empty()
                    && branches.iter().all(|branch| {
                        branch
                            .as_object()
                            .and_then(|branch| branch.get("type"))
                            .and_then(Value::as_str)
                            == Some("object")
                    })
            })
    });
    if !object_only_union {
        return Err(invalid_mcp_parameters(tool_name));
    }
    // OpenAI-compatible function schemas (and the corresponding schema
    // validators used by other providers) require the root schema to declare
    // an object type. Cursor's app-control MCP sometimes sends an object-only
    // `anyOf`/`oneOf` schema without that root annotation. Preserve the union
    // while adding the annotation to the model-facing copy.
    schema.insert("type".into(), Value::String("object".into()));
    Ok(parameters)
}

fn invalid_mcp_parameters(tool_name: &str) -> Error {
    Error::Protocol(format!(
        "MCP tool {tool_name} input schema must describe an object"
    ))
}

fn prost_value(value: &prost_types::Value) -> Value {
    use prost_types::value::Kind;
    match value.kind.as_ref() {
        None | Some(Kind::NullValue(_)) => Value::Null,
        Some(Kind::NumberValue(value)) => {
            // Protobuf stores all numbers as f64, but schema constraints need integer JSON tokens.
            let integer = *value as i128;
            let number = (integer as f64 == *value)
                .then(|| serde_json::Number::from_i128(integer))
                .flatten()
                .or_else(|| serde_json::Number::from_f64(*value));
            number.map(Value::Number).unwrap_or(Value::Null)
        }
        Some(Kind::StringValue(value)) => Value::String(value.clone()),
        Some(Kind::BoolValue(value)) => Value::Bool(*value),
        Some(Kind::StructValue(value)) => Value::Object(
            value
                .fields
                .iter()
                .map(|(key, value)| (key.clone(), prost_value(value)))
                .collect(),
        ),
        Some(Kind::ListValue(value)) => {
            Value::Array(value.values.iter().map(prost_value).collect())
        }
    }
}

fn xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(content: &str) -> pb::CursorRule {
        pb::CursorRule {
            content: content.into(),
            ..Default::default()
        }
    }

    #[test]
    fn mcp_protobuf_schema_preserves_integer_constraints() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "url": {"type": "string", "minLength": 1, "maxLength": 2048},
                "items": {
                    "type": "array",
                    "minItems": 0,
                    "maxItems": 10,
                    "items": {"anyOf": [{"type": "string", "minLength": 1}]}
                },
                "ratio": {"type": "number", "minimum": -1, "multipleOf": 0.25}
            }
        });
        let wire = prost_types::Value {
            kind: Some(prost_types::value::Kind::StructValue(prost_types::Struct {
                fields: crate::cursor::tools::codec::json_object_to_prost(
                    schema.as_object().unwrap(),
                )
                .into_iter()
                .collect(),
            })),
        };
        let context = pb::RequestContext {
            tools: vec![pb::McpToolDefinition {
                name: "user-lanhu-lanhu_design".into(),
                input_schema: Some(wire.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let tools = dynamic_mcp(&pb::AgentRunRequest::default(), &context).unwrap();
        let (captured, definition) = tools.values().next().unwrap();
        assert_eq!(captured.input_schema.as_ref(), Some(&wire));
        assert_eq!(definition.parameters.to_string(), schema.to_string());
    }

    #[test]
    fn meta_mcp_tools_emit_slim_catalog_and_skip_duplicate_dynamic_tools() {
        let context = pb::RequestContext {
            tools: vec![
                pb::McpToolDefinition {
                    name: "user-sorftime-product_detail".into(),
                    provider_identifier: "user-sorftime".into(),
                    tool_name: "product_detail".into(),
                    description: "huge description".into(),
                    input_schema_json: Some(
                        r#"{"type":"object","properties":{"asin":{"type":"string"}}}"#.into(),
                    ),
                    ..Default::default()
                },
                pb::McpToolDefinition {
                    name: "cursor-ide-browser-browser_navigate".into(),
                    provider_identifier: "cursor-ide-browser".into(),
                    tool_name: "browser_navigate".into(),
                    description: "navigate".into(),
                    input_schema_json: Some(
                        r#"{"type":"object","properties":{"url":{"type":"string"}}}"#.into(),
                    ),
                    ..Default::default()
                },
            ],
            mcp_meta_tool_options: Some(pb::McpMetaToolOptions {
                enabled: true,
                mcp_descriptors: vec![pb::McpDescriptor {
                    server_name: "user-sorftime".into(),
                    server_identifier: "user-sorftime".into(),
                    tools: vec![
                        pb::McpToolDescriptor {
                            tool_name: "product_detail".into(),
                            description: Some("huge description".into()),
                            input_schema_json: Some(
                                r#"{"type":"object","properties":{"asin":{"type":"string"}}}"#
                                    .into(),
                            ),
                            ..Default::default()
                        },
                        pb::McpToolDescriptor {
                            tool_name: "keyword_search".into(),
                            definition_path: Some("/tmp/keyword_search.json".into()),
                            description: Some("search keywords".into()),
                            input_schema_json: Some(r#"{"type":"object"}"#.into()),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };

        let compiled = compile_context(&context, "2026-12-12");
        assert!(compiled.contains("<mcp_meta_tools>"));
        assert!(compiled.contains("<mcp_tool name=\"product_detail\"/>"));
        assert!(compiled.contains("<definition_path>/tmp/keyword_search.json</definition_path>"));
        assert!(!compiled.contains("<description>"));
        assert!(!compiled.contains("<input_schema>"));
        assert!(compiled.contains("GetMcpTools"));

        let dynamic = dynamic_mcp(&pb::AgentRunRequest::default(), &context).unwrap();
        assert_eq!(dynamic.len(), 1);
        assert!(dynamic.contains_key("cursor-ide-browser-browser_navigate"));
        assert!(!dynamic.contains_key("user-sorftime-product_detail"));
    }

    #[test]
    fn disabled_mcp_meta_tool_options_keeps_dynamic_tools_and_omits_catalog() {
        let context = pb::RequestContext {
            tools: vec![pb::McpToolDefinition {
                name: "user-sorftime-product_detail".into(),
                provider_identifier: "user-sorftime".into(),
                tool_name: "product_detail".into(),
                description: "desc".into(),
                input_schema_json: Some(r#"{"type":"object"}"#.into()),
                ..Default::default()
            }],
            mcp_meta_tool_options: Some(pb::McpMetaToolOptions {
                enabled: false,
                mcp_descriptors: vec![pb::McpDescriptor {
                    server_name: "user-sorftime".into(),
                    server_identifier: "user-sorftime".into(),
                    tools: vec![pb::McpToolDescriptor {
                        tool_name: "product_detail".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };

        let compiled = compile_context(&context, "2026-12-12");
        assert!(!compiled.contains("<mcp_meta_tools>"));
        assert!(meta_mcp_routes(&context).is_empty());

        let dynamic = dynamic_mcp(&pb::AgentRunRequest::default(), &context).unwrap();
        assert!(dynamic.contains_key("user-sorftime-product_detail"));
    }

    #[test]
    fn protobuf_numbers_preserve_fractions_and_integer_boundaries() {
        for (number, expected) in [
            (0.0, serde_json::json!(0)),
            (-0.0, serde_json::json!(0)),
            (-1.0, serde_json::json!(-1)),
            (0.25, serde_json::json!(0.25)),
            (-0.25, serde_json::json!(-0.25)),
            (i64::MIN as f64, serde_json::json!(i64::MIN)),
            (i64::MAX as f64, serde_json::json!(1_u64 << 63)),
            (u64::MAX as f64, serde_json::json!(u64::MAX as f64)),
            (-1e100, serde_json::json!(-1e100)),
            (1e100, serde_json::json!(1e100)),
            (f64::NAN, Value::Null),
            (f64::INFINITY, Value::Null),
            (f64::NEG_INFINITY, Value::Null),
        ] {
            let value = prost_value(&prost_types::Value {
                kind: Some(prost_types::value::Kind::NumberValue(number)),
            });
            assert_eq!(value.to_string(), expected.to_string(), "{number}");
        }
    }

    #[test]
    fn merge_local_rules_appends_and_dedupes_by_content() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("a.md"), "shared rule").unwrap();
        std::fs::write(directory.path().join("b.md"), "local only rule").unwrap();
        std::fs::write(directory.path().join("c.md"), "   \n").unwrap();

        let mut context = pb::RequestContext {
            non_file_rules: vec![rule("  shared rule  ")],
            ..Default::default()
        };
        merge_local_rules(&mut context, directory.path());

        let contents = context
            .non_file_rules
            .iter()
            .map(|rule| rule.content.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            contents,
            ["  shared rule  ", "local only rule"],
            "IDE-sent duplicate is kept once and blank local rules are skipped"
        );
    }

    #[test]
    fn merge_local_rules_survives_a_missing_directory() {
        let directory = tempfile::tempdir().unwrap();
        let mut context = pb::RequestContext::default();
        merge_local_rules(&mut context, &directory.path().join("nested/rules"));
        assert!(context.non_file_rules.is_empty());
    }

    #[test]
    fn has_context_content_tracks_renderable_sections_only() {
        let tools_only = pb::RequestContext {
            tools: vec![pb::McpToolDefinition {
                name: "direct-tool".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(!has_context_content(&tools_only));

        let with_git = pb::RequestContext {
            git_repos: vec![pb::GitRepoInfo {
                path: "/repo".into(),
                status: "clean".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(has_context_content(&with_git));
    }
}
