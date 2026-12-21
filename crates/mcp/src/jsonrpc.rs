//! MCP JSON-RPC 2.0 报文构造与响应解析（`initialize`、`tools/list`、`tools/call`）。

use serde_json::{Value, json};

use crate::{
    error::McpError,
    types::{McpRemoteTool, McpServerName},
};

pub(crate) const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

pub(crate) fn build_request(id: u64, method: &str, params: &Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    })
}

pub(crate) fn build_notification(method: &str, params: &Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
    })
}

pub(crate) fn initialize_params() -> Value {
    json!({
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "capabilities": {},
        "clientInfo": {
            "name": "pagent",
            "version": "0.1.0",
        }
    })
}

pub(crate) fn unwrap_rpc_result(server: &str, envelope: &Value) -> Result<Value, McpError> {
    if let Some(err_obj) = envelope.get("error") {
        let code = err_obj.get("code").and_then(Value::as_i64).unwrap_or(-1);
        let msg = err_obj
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown JSON-RPC error");
        return Err(McpError::Protocol {
            server: server.to_owned(),
            message: format!("RPC error {code}: {msg}"),
        });
    }
    envelope
        .get("result")
        .cloned()
        .ok_or_else(|| McpError::Protocol {
            server: server.to_owned(),
            message: "JSON-RPC response missing both result and error".to_owned(),
        })
}

pub(crate) fn parse_tools_page(
    server: &McpServerName,
    result: &Value,
) -> Result<(Vec<McpRemoteTool>, Option<String>), McpError> {
    let list = result
        .get("tools")
        .and_then(Value::as_array)
        .ok_or_else(|| McpError::Protocol {
            server: server.as_str().to_owned(),
            message: "tools/list response missing 'tools' array".to_owned(),
        })?;

    let mut tools = Vec::with_capacity(list.len());
    for item in list {
        let Some(name) = item
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let description = item
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let input_schema_json = item
            .get("inputSchema")
            .map_or_else(|| "{}".to_owned(), Value::to_string);
        // 缺失 readOnlyHint 一律 Fail-Closed 视为 false（不可并发且受只读沙箱保护）
        let read_only_hint = item
            .get("annotations")
            .and_then(|a| a.get("readOnlyHint"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        tools.push(McpRemoteTool {
            server: server.clone(),
            name: name.to_owned(),
            description,
            input_schema_json,
            read_only_hint,
        });
    }

    let next_cursor = result
        .get("nextCursor")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    Ok((tools, next_cursor))
}

pub(crate) fn extract_call_tool_text(server: &str, result: &Value) -> Result<String, McpError> {
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut parts = Vec::new();
    if let Some(items) = result.get("content").and_then(Value::as_array) {
        for item in items {
            if item.get("type").and_then(Value::as_str) == Some("text")
                && let Some(text) = item.get("text").and_then(Value::as_str)
            {
                parts.push(text.to_owned());
            } else {
                parts.push(item.to_string());
            }
        }
    }
    let joined = parts.join("\n");
    if is_error {
        return Err(McpError::Protocol {
            server: server.to_owned(),
            message: if joined.is_empty() {
                "remote tool returned isError=true".to_owned()
            } else {
                joined
            },
        });
    }
    Ok(joined)
}
