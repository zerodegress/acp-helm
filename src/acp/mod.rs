pub mod transport;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum JsonRpcId {
    Number(i64),
    String(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub id: JsonRpcId,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: JsonRpcId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcNotification {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

#[derive(Debug, Clone)]
pub enum IncomingMessage {
    Response(JsonRpcResponse),
    Request(JsonRpcRequest),
    Notification(JsonRpcNotification),
}

/// Classifies an incoming JSON-RPC 2.0 object into response, request, or notification.
pub fn parse_incoming(line: &str) -> Result<IncomingMessage, serde_json::Error> {
    let value: Value = serde_json::from_str(line)?;
    let has_id = value.get("id").is_some_and(|v| !v.is_null());
    let has_method = value.get("method").is_some_and(Value::is_string);
    if has_method && has_id {
        Ok(IncomingMessage::Request(serde_json::from_value(value)?))
    } else if has_method {
        Ok(IncomingMessage::Notification(serde_json::from_value(value)?))
    } else {
        Ok(IncomingMessage::Response(serde_json::from_value(value)?))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientInfo {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientCapabilities {}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeParams {
    pub protocol_version: u32,
    pub client_capabilities: ClientCapabilities,
    pub client_info: ClientInfo,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResult {
    #[serde(default)]
    pub protocol_version: Option<u32>,
    #[serde(default)]
    pub agent_capabilities: Option<Value>,
    #[serde(default)]
    pub agent_info: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionNewParams {
    pub cwd: String,
    #[serde(default)]
    pub mcp_servers: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLoadParams {
    pub session_id: String,
    pub cwd: String,
    #[serde(default)]
    pub mcp_servers: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionNewResult {
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PromptContent {
    Text { text: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionPromptParams {
    pub session_id: String,
    pub prompt: Vec<PromptContent>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionPromptResult {
    #[serde(default)]
    pub stop_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCancelParams {
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUpdateParams {
    #[serde(default)]
    pub session_id: String,
    pub update: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanEntry {
    pub content: String,
    #[serde(default)]
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionOption {
    pub option_id: String,
    pub name: String,
    #[serde(default)]
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionToolCall {
    #[serde(default)]
    pub tool_call_id: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestPermissionParams {
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub tool_call: Option<PermissionToolCall>,
    #[serde(default)]
    pub options: Vec<PermissionOption>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PermissionOutcome {
    #[serde(rename_all = "camelCase")]
    Selected { option_id: String },
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PermissionResponseResult {
    pub outcome: PermissionOutcome,
}

#[derive(Debug, Clone)]
pub enum ParsedUpdate {
    AgentMessageChunk {
        text: String,
    },
    AgentThoughtChunk {
        text: String,
    },
    Plan {
        entries: Vec<PlanEntry>,
    },
    ToolCall {
        tool_call_id: String,
        title: Option<String>,
        kind: Option<String>,
        status: Option<String>,
        error: Option<String>,
    },
    ToolCallUpdate {
        tool_call_id: String,
        title: Option<String>,
        kind: Option<String>,
        status: Option<String>,
        error: Option<String>,
    },
    Other {
        kind: String,
    },
}

fn extract_chunk_text(update: &Value) -> String {
    if let Some(text) = update
        .get("content")
        .and_then(|c| c.get("text"))
        .and_then(Value::as_str)
    {
        return text.to_string();
    }
    if let Some(text) = update.get("text").and_then(Value::as_str) {
        return text.to_string();
    }
    if let Some(arr) = update.get("content").and_then(Value::as_array) {
        let mut out = String::new();
        for item in arr {
            if let Some(t) = item.get("text").and_then(Value::as_str) {
                out.push_str(t);
            }
        }
        return out;
    }
    String::new()
}

fn extract_tool_error(update: &Value) -> Option<String> {
    if let Some(err) = update.get("error") {
        if let Some(s) = err.as_str() {
            return Some(s.to_string());
        }
        if let Some(msg) = err.get("message").and_then(Value::as_str) {
            return Some(msg.to_string());
        }
        if !err.is_null() {
            return Some(err.to_string());
        }
    }
    if let Some(content) = update.get("content").and_then(Value::as_array) {
        for item in content {
            if let Some(text) = item
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
                && !text.is_empty()
            {
                return Some(text.to_string());
            }
            if let Some(text) = item.get("text").and_then(Value::as_str)
                && !text.is_empty()
            {
                return Some(text.to_string());
            }
        }
    }
    update
        .get("rawOutput")
        .and_then(|o| o.get("error").or_else(|| o.get("message")))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
}

/// Parses an ACP `session/update` payload into a typed variant.
pub fn parse_session_update(update: &Value) -> ParsedUpdate {
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("unknown");

    match kind {
        "agent_message_chunk" => ParsedUpdate::AgentMessageChunk {
            text: extract_chunk_text(update),
        },
        "agent_thought_chunk" => ParsedUpdate::AgentThoughtChunk {
            text: extract_chunk_text(update),
        },
        "plan" => {
            let entries = update
                .get("entries")
                .cloned()
                .and_then(|v| serde_json::from_value::<Vec<PlanEntry>>(v).ok())
                .unwrap_or_default();
            ParsedUpdate::Plan { entries }
        }
        "tool_call" | "tool_call_update" => {
            let tool_call_id = update
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string();
            let title = update
                .get("title")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let tool_kind = update
                .get("kind")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let status = update
                .get("status")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let error = extract_tool_error(update);
            if kind == "tool_call" {
                ParsedUpdate::ToolCall {
                    tool_call_id,
                    title,
                    kind: tool_kind,
                    status,
                    error,
                }
            } else {
                ParsedUpdate::ToolCallUpdate {
                    tool_call_id,
                    title,
                    kind: tool_kind,
                    status,
                    error,
                }
            }
        }
        other => ParsedUpdate::Other {
            kind: other.to_string(),
        },
    }
}
