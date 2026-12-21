//! Dispatches command execution Tool calls.
//! Direct Exec and dynamic MCP dispatch.

use crate::{cursor::protocol::proto::agent::v1 as pb, model::ToolCall, Error, Result};

use super::{normalized, ToolStart};
use crate::cursor::tools::{
    codec,
    runtime::{CursorToolRuntime, ExecContext},
    tool_call_result as result,
};

pub(super) async fn start(
    runtime: &CursorToolRuntime,
    call: &ToolCall,
    context: &ExecContext,
) -> Result<ToolStart> {
    let message = match normalized(&call.name).as_str() {
        "getmcptools" => {
            let id = runtime.reserve_exec(call, context).await?;
            codec::mcp_state_request(id, call)
        }
        "callmcptool" => {
            let server = required(call, "server")?;
            let tool = required(call, "toolName")?;
            let (resolved_server, route) = if let Some(route) = context
                .mcp_routes
                .get(&(server.to_string(), tool.to_string()))
            {
                (server.to_string(), route.clone())
            } else if let Some(discovered) = runtime.mcp_route(server, tool).await {
                (discovered.server_identifier, discovered.route)
            } else {
                return Ok(ToolStart {
                    messages: Vec::new(),
                    completion: Some(result::mcp_failure(
                        call,
                        format!("MCP descriptor not found for {server}/{tool}"),
                    )?),
                });
            };
            let id = runtime.reserve_exec(call, context).await?;
            match codec::mcp_meta_request(id, call, &resolved_server, &route) {
                Ok(message) => message,
                Err(error) => {
                    runtime.discard_exec(id).await;
                    return Err(error);
                }
            }
        }
        _ => {
            let id = runtime.reserve_exec(call, context).await?;
            match codec::request(id, call, context) {
                Ok(message) => message,
                Err(error) => {
                    runtime.discard_exec(id).await;
                    return Err(error);
                }
            }
        }
    };
    Ok(ToolStart {
        messages: vec![message],
        completion: None,
    })
}

fn required<'a>(call: &'a ToolCall, name: &str) -> Result<&'a str> {
    call.arguments
        .get(name)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| Error::Protocol(format!("{} is missing {name}", call.name)))
}

pub(super) async fn start_dynamic(
    runtime: &CursorToolRuntime,
    call: &ToolCall,
    definition: &pb::McpToolDefinition,
    context: &ExecContext,
) -> Result<ToolStart> {
    let id = runtime
        .reserve_dynamic_mcp(call, context, definition)
        .await?;
    let message = match codec::mcp_request(id, call, definition) {
        Ok(message) => message,
        Err(error) => {
            runtime.discard_exec(id).await;
            return Err(error);
        }
    };
    Ok(ToolStart {
        messages: vec![message],
        completion: None,
    })
}
