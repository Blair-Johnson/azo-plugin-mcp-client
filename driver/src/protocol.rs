use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};
use sha1::{Digest as _, Sha1};

use crate::config::{McpServerConfig, clean_token, hex_encode};

pub const MODERN_PROTOCOL_VERSIONS: &[&str] = &["2026-07-28"];
pub const LEGACY_PROTOCOL_VERSIONS: &[&str] =
    &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

pub const PROTOCOL_VERSION_META: &str = "io.modelcontextprotocol/protocolVersion";
pub const CLIENT_INFO_META: &str = "io.modelcontextprotocol/clientInfo";
pub const CLIENT_CAPABILITIES_META: &str = "io.modelcontextprotocol/clientCapabilities";
pub const SERVER_INFO_META: &str = "io.modelcontextprotocol/serverInfo";

pub const UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;
pub const MAX_FUNCTION_NAME: usize = 64;

pub const RESERVED_CONTROL_NAMES: &[&str] = &[
    "mcp_status",
    "mcp_list_tools",
    "mcp_enable_tool",
    "mcp_tool_schema",
    "mcp_call_tool",
    "mcp_virtual_tool_router",
];

pub fn client_info_json() -> Value {
    json!({
        "name": "agent-zoo-userspace-mcp-client",
        "version": "0.2.0",
    })
}

pub fn is_modern_error_code(code: i64) -> bool {
    matches!(code, -32020 | -32021 | UNSUPPORTED_PROTOCOL_VERSION)
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ProtocolEra {
    Modern,
    Legacy,
}

#[derive(Clone, Debug)]
pub enum McpError {
    Rpc {
        method: String,
        server: String,
        code: i64,
        message: String,
        data: Option<Value>,
    },
    Timeout(String),
    Cancelled(String),
    Other(String),
}

impl std::fmt::Display for McpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rpc {
                method,
                server,
                code,
                message,
                data,
            } => {
                if let Some(d) = data {
                    write!(
                        f,
                        "{method} failed on {server}: [{code}] {message} data={}",
                        serde_json::to_string(d).unwrap_or_default()
                    )
                } else {
                    write!(f, "{method} failed on {server}: [{code}] {message}")
                }
            }
            Self::Timeout(m) | Self::Cancelled(m) | Self::Other(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for McpError {}

pub fn select_modern_version(
    server_name: &str,
    versions_val: Option<&Value>,
) -> Result<(String, Vec<String>), McpError> {
    let Some(arr) = versions_val.and_then(Value::as_array) else {
        return Err(McpError::Other(String::from(
            "MCP server returned missing or invalid supported versions",
        )));
    };
    if arr.is_empty() || !arr.iter().all(|v| v.is_string()) {
        return Err(McpError::Other(String::from(
            "MCP server returned missing or invalid supported versions",
        )));
    }
    let supported: Vec<String> = arr
        .iter()
        .filter_map(Value::as_str)
        .map(String::from)
        .collect();
    for &wanted in MODERN_PROTOCOL_VERSIONS {
        if supported.iter().any(|s| s == wanted) {
            return Ok((wanted.to_string(), supported));
        }
    }
    Err(McpError::Other(format!(
        "No mutually supported modern MCP version for {server_name}: {supported:?}"
    )))
}

pub fn validate_server_info(info: Option<&Value>) -> Result<Map<String, Value>, McpError> {
    let Some(obj) = info.and_then(Value::as_object) else {
        return Err(McpError::Other(String::from(
            "MCP server returned missing or invalid serverInfo",
        )));
    };
    if !obj.get("name").is_some_and(Value::is_string)
        || !obj.get("version").is_some_and(Value::is_string)
    {
        return Err(McpError::Other(String::from(
            "MCP server returned missing or invalid serverInfo",
        )));
    }
    Ok(obj.clone())
}

pub fn validate_capabilities_and_instructions(
    result: &Map<String, Value>,
) -> Result<(Map<String, Value>, Option<String>), McpError> {
    let Some(caps) = result.get("capabilities").and_then(Value::as_object) else {
        return Err(McpError::Other(String::from(
            "MCP server returned missing or invalid capabilities",
        )));
    };
    let instructions = match result.get("instructions") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            return Err(McpError::Other(String::from(
                "MCP server returned invalid instructions",
            )));
        }
    };
    Ok((caps.clone(), instructions))
}

pub fn build_rpc_request(
    request_id: u64,
    method: &str,
    params: Option<Map<String, Value>>,
    era: ProtocolEra,
    protocol_version: Option<&str>,
) -> Value {
    let mut msg = Map::new();
    msg.insert("jsonrpc".into(), Value::String("2.0".into()));
    msg.insert("id".into(), Value::Number(serde_json::Number::from(request_id)));
    msg.insert("method".into(), Value::String(method.into()));

    if era == ProtocolEra::Modern {
        let mut req_params = params.unwrap_or_default();
        let mut meta = req_params
            .get("_meta")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        if let Some(ver) = protocol_version {
            meta.insert(PROTOCOL_VERSION_META.into(), Value::String(ver.into()));
        } else {
            meta.insert(PROTOCOL_VERSION_META.into(), Value::Null);
        }
        meta.insert(CLIENT_INFO_META.into(), client_info_json());
        meta.insert(CLIENT_CAPABILITIES_META.into(), json!({}));
        req_params.insert("_meta".into(), Value::Object(meta));
        msg.insert("params".into(), Value::Object(req_params));
    } else if let Some(p) = params {
        msg.insert("params".into(), Value::Object(p));
    }
    Value::Object(msg)
}

pub fn parse_rpc_response_body(
    method: &str,
    server_name: &str,
    era: ProtocolEra,
    expected_id: u64,
    response: &Value,
) -> Result<(Map<String, Value>, Option<Map<String, Value>>), McpError> {
    let Some(obj) = response.as_object() else {
        return Err(McpError::Other(format!(
            "Malformed JSON-RPC response to {method} on {server_name}"
        )));
    };
    let has_result = obj.contains_key("result");
    let has_error = obj.contains_key("error");
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") || has_result == has_error {
        return Err(McpError::Other(format!(
            "Malformed JSON-RPC response to {method} on {server_name}"
        )));
    }
    if obj.get("id").and_then(Value::as_u64) != Some(expected_id) {
        return Err(McpError::Other(format!(
            "MCP server {server_name} returned mismatched response id for {method}"
        )));
    }
    if has_error {
        let err_obj = obj.get("error").and_then(Value::as_object).ok_or_else(|| {
            McpError::Other(format!("Malformed JSON-RPC error from {server_name}"))
        })?;
        let code = err_obj.get("code").and_then(Value::as_i64).ok_or_else(|| {
            McpError::Other(format!("Malformed JSON-RPC error from {server_name}"))
        })?;
        let message = err_obj
            .get("message")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                McpError::Other(format!("Malformed JSON-RPC error from {server_name}"))
            })?
            .to_string();
        let data = err_obj.get("data").cloned();
        return Err(McpError::Rpc {
            method: method.to_string(),
            server: server_name.to_string(),
            code,
            message,
            data,
        });
    }

    let result = obj
        .get("result")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            McpError::Other(format!(
                "{method} on {server_name} returned a non-object result"
            ))
        })?
        .clone();

    let mut updated_server_info = None;
    if era == ProtocolEra::Modern {
        let result_type = result
            .get("resultType")
            .and_then(Value::as_str)
            .unwrap_or("complete");
        if result_type != "complete" {
            return Err(McpError::Other(format!(
                "{method} returned unsupported resultType '{result_type}'; no optional client capabilities are enabled"
            )));
        }
        if let Some(meta_val) = result.get("_meta") {
            let Some(meta) = meta_val.as_object() else {
                return Err(McpError::Other(format!(
                    "{method} returned malformed result metadata"
                )));
            };
            if let Some(info_val) = meta.get(SERVER_INFO_META) {
                updated_server_info = Some(validate_server_info(Some(info_val))?);
            }
        }
    }

    Ok((result, updated_server_info))
}

/// Incremental SSE (`text/event-stream`) parser collecting `data:` lines into JSON objects.
///
/// Buffers raw bytes until `\n` before UTF-8 decoding so multi-byte characters split across
/// TCP/TLS chunks are never corrupted.
#[derive(Default)]
pub struct SseParser {
    buf: Vec<u8>,
    data_lines: Vec<String>,
}

impl SseParser {
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Result<Vec<Value>, McpError> {
        self.buf.extend_from_slice(chunk);
        let mut events = Vec::new();
        while let Some(nl_idx) = self.buf.iter().position(|&b| b == b'\n') {
            let mut line_bytes: Vec<u8> = self.buf.drain(..=nl_idx).collect();
            line_bytes.pop(); // strip '\n'
            if line_bytes.last() == Some(&b'\r') {
                line_bytes.pop();
            }
            let line = String::from_utf8_lossy(&line_bytes);
            if let Some(ev) = self.process_line(&line)? {
                events.push(ev);
            }
        }
        Ok(events)
    }

    #[allow(dead_code)]
    pub fn push_chunk(&mut self, chunk: &str) -> Result<Vec<Value>, McpError> {
        self.push_bytes(chunk.as_bytes())
    }

    pub fn finish(&mut self) -> Result<Vec<Value>, McpError> {
        let mut events = Vec::new();
        if !self.buf.is_empty() {
            let mut line_bytes = std::mem::take(&mut self.buf);
            if line_bytes.last() == Some(&b'\r') {
                line_bytes.pop();
            }
            let line = String::from_utf8_lossy(&line_bytes);
            if let Some(ev) = self.process_line(&line)? {
                events.push(ev);
            }
        }
        if let Some(ev) = self.flush_event()? {
            events.push(ev);
        }
        Ok(events)
    }

    fn process_line(&mut self, line: &str) -> Result<Option<Value>, McpError> {
        if line.is_empty() {
            return self.flush_event();
        }
        if line.starts_with(':') {
            return Ok(None);
        }
        if let Some(rest) = line.strip_prefix("data:") {
            let value = rest.strip_prefix(' ').unwrap_or(rest);
            self.data_lines.push(value.to_string());
        }
        Ok(None)
    }

    fn flush_event(&mut self) -> Result<Option<Value>, McpError> {
        if self.data_lines.is_empty() {
            return Ok(None);
        }
        let joined = self.data_lines.join("\n");
        self.data_lines.clear();
        let parsed: Value = serde_json::from_str(&joined)
            .map_err(|_| McpError::Other(String::from("MCP HTTP server returned invalid SSE JSON")))?;
        if !parsed.is_object() {
            return Err(McpError::Other(String::from(
                "MCP HTTP server returned a non-object SSE message",
            )));
        }
        Ok(Some(parsed))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct VirtualToolEntry {
    pub virtual_name: String,
    pub server_name: String,
    pub tool_name: String,
    pub description: String,
    pub parameters: Value,
}

impl VirtualToolEntry {
    pub fn to_wire_json(&self) -> Value {
        json!({
            "virtual_name": self.virtual_name,
            "server_name": self.server_name,
            "tool_name": self.tool_name,
            "description": self.description,
            "parameters": self.parameters,
        })
    }
}

fn floor_char_boundary(s: &str, max_bytes: usize) -> usize {
    if max_bytes >= s.len() {
        return s.len();
    }
    let mut idx = max_bytes;
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

pub fn shorten_tool_name(name: &str) -> String {
    if name.len() <= MAX_FUNCTION_NAME {
        return name.to_string();
    }
    let mut hasher = Sha1::new();
    hasher.update(name.as_bytes());
    let digest = hex_encode(&hasher.finalize()[..4]);
    let keep = MAX_FUNCTION_NAME - digest.len() - 1;
    let safe_keep = floor_char_boundary(name, keep);
    let prefix = name[..safe_keep].trim_end_matches(['_', '-']);
    format!("{prefix}_{digest}")
}

pub fn build_virtual_tools_for_server(
    cfg: &McpServerConfig,
    raw_tools: &[Value],
    existing_other_names: &BTreeSet<String>,
) -> BTreeMap<String, VirtualToolEntry> {
    let mut used_names: BTreeSet<String> = existing_other_names.clone();
    for &reserved in RESERVED_CONTROL_NAMES {
        used_names.insert(reserved.to_string());
    }

    let prefix = cfg
        .tool_prefix
        .clone()
        .unwrap_or_else(|| format!("mcp_{}_", clean_token(&cfg.name)));

    let mut installed = BTreeMap::new();
    for tool in raw_tools {
        let Some(obj) = tool.as_object() else {
            continue;
        };
        let raw_name = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if raw_name.is_empty() {
            continue;
        }
        let description = obj
            .get("description")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .unwrap_or_else(|| format!("MCP tool {raw_name} from server {}", cfg.name));

        let mut params = match obj.get("inputSchema").and_then(Value::as_object) {
            Some(m) => m.clone(),
            None => Map::new(),
        };
        params
            .entry("type".to_string())
            .or_insert_with(|| Value::String("object".into()));
        params
            .entry("properties".to_string())
            .or_insert_with(|| Value::Object(Map::new()));

        let mut virtual_name = shorten_tool_name(&format!("{prefix}{}", clean_token(raw_name)));
        if used_names.contains(&virtual_name) {
            let mut hasher = Sha1::new();
            hasher.update(format!("{}:{raw_name}", cfg.name).as_bytes());
            let digest = hex_encode(&hasher.finalize()[..4]);
            virtual_name = shorten_tool_name(&format!("{virtual_name}_{digest}"));
        }
        used_names.insert(virtual_name.clone());
        installed.insert(
            virtual_name.clone(),
            VirtualToolEntry {
                virtual_name,
                server_name: cfg.name.clone(),
                tool_name: raw_name.to_string(),
                description,
                parameters: Value::Object(params),
            },
        );
    }
    installed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TransportKind;

    #[test]
    fn shorten_and_dedup_virtual_names() {
        let long = "mcp_very_long_server_name_with_extra_characters_and_a_really_really_long_tool_name";
        let short = shorten_tool_name(long);
        assert!(short.len() <= MAX_FUNCTION_NAME);

        let cfg = McpServerConfig {
            raw_name: "demo".into(),
            name: "demo".into(),
            key_hash: "0123456789abcdef".into(),
            transport: TransportKind::Stdio,
            command: Some("echo".into()),
            args: vec![],
            env: BTreeMap::new(),
            cwd: None,
            url: None,
            headers: BTreeMap::new(),
            verify_ssl: true,
            ca_file: None,
            enabled: true,
            timeout_seconds: 15.0,
            tool_prefix: Some("mcp_".into()),
        };
        let tools = vec![
            json!({"name": "status", "description": "collides with reserved mcp_status"}),
            json!({"name": "echo", "description": "first"}),
            json!({"name": "echo!", "description": "same cleaned token"}),
        ];
        let map = build_virtual_tools_for_server(&cfg, &tools, &BTreeSet::new());
        assert_eq!(map.len(), 3);
        assert!(!map.contains_key("mcp_status"));
        assert!(map.contains_key("mcp_echo"));
    }

    #[test]
    fn sse_parser_handles_comments_multiline_and_eof() {
        let mut parser = SseParser::default();
        let ev1 = parser
            .push_chunk(": keepalive\nevent: message\ndata: {\"jsonrpc\":\"2.0\",\ndata: \"id\":1,\"result\":{\"ok\":true}}\n\n")
            .unwrap();
        assert_eq!(ev1.len(), 1);
        assert_eq!(ev1[0]["id"], 1);
        let ev2 = parser
            .push_chunk("data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\"}")
            .unwrap();
        assert!(ev2.is_empty());
        let tail = parser.finish().unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0]["method"], "notifications/tools/list_changed");
    }

    #[test]
    fn modern_version_negotiation_validation() {
        let (ver, sup) = select_modern_version("s", Some(&json!(["2026-07-28", "2026-01-01"]))).unwrap();
        assert_eq!(ver, "2026-07-28");
        assert_eq!(sup.len(), 2);

        assert!(select_modern_version("s", Some(&json!(["2099-01-01"]))).is_err());
    }

    #[test]
    fn shorten_tool_name_handles_multibyte_utf8_straddling_byte_55() {
        // 53 ASCII bytes + 4-byte emoji (bytes 53..57) + more ASCII > 64 bytes total.
        let mut name = "a".repeat(53);
        name.push('🚀');
        name.push_str("_extra_long_suffix_padding");
        assert!(!name.is_char_boundary(55));
        assert!(name.len() > MAX_FUNCTION_NAME);

        let shortened = shorten_tool_name(&name);
        assert!(shortened.len() <= MAX_FUNCTION_NAME);
        assert!(shortened.starts_with(&"a".repeat(53)));
        assert!(!shortened.contains('🚀'));
    }

    #[test]
    fn sse_parser_preserves_multibyte_emoji_split_across_chunks() {
        let full = "data: {\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{\"text\":\"launch 🚀 ok\"}}\n\n";
        let bytes = full.as_bytes();
        // Find the 4-byte UTF-8 sequence for 🚀 (0xF0 0x9F 0x9A 0x80) and split right through the middle!
        let emoji_pos = full.find('🚀').unwrap();
        let split_at = emoji_pos + 2;
        assert!(!full.is_char_boundary(split_at));

        let mut parser = SseParser::default();
        let ev1 = parser.push_bytes(&bytes[..split_at]).unwrap();
        assert!(ev1.is_empty());
        let ev2 = parser.push_bytes(&bytes[split_at..]).unwrap();
        assert_eq!(ev2.len(), 1);
        assert_eq!(ev2[0]["id"], 7);
        assert_eq!(ev2[0]["result"]["text"], "launch 🚀 ok");
    }
}
