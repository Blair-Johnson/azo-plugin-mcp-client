use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use url::Url;

pub const DEFAULT_TIMEOUT_SECONDS: f64 = 15.0;
pub const MAX_SERVER_TIMEOUT_SECONDS: f64 = 600.0;
pub const DEFAULT_DISCOVERY_POLL_SECONDS: u64 = 120;
pub const MIN_DISCOVERY_POLL_SECONDS: u64 = 10;
pub const MAX_DISCOVERY_POLL_SECONDS: u64 = 3600;

const RESERVED_HTTP_HEADERS: &[&str] = &[
    "accept",
    "content-type",
    "mcp-method",
    "mcp-protocol-version",
    "mcp-session-id",
];

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, PartialEq)]
pub enum TransportKind {
    Stdio,
    Http,
}

impl TransportKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Stdio => "stdio",
            Self::Http => "http",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct McpServerConfig {
    pub raw_name: String,
    pub name: String,
    pub key_hash: String,
    pub transport: TransportKind,
    pub command: Option<String>,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: Option<String>,
    pub url: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub verify_ssl: bool,
    pub ca_file: Option<String>,
    pub enabled: bool,
    pub timeout_seconds: f64,
    pub tool_prefix: Option<String>,
}

impl McpServerConfig {
    pub fn summary_json(&self) -> Value {
        json!({
            "raw_name": self.raw_name,
            "name": self.name,
            "key_hash": self.key_hash,
            "transport": self.transport.as_str(),
            "enabled": self.enabled,
            "timeout_seconds": self.timeout_seconds.round() as u64,
        })
    }
}

#[derive(Clone, Debug)]
pub struct LoadedConfig {
    pub config_error: Option<String>,
    pub schema_mode: String,
    pub discovery_interval_seconds: u64,
    pub servers: BTreeMap<String, McpServerConfig>,
    pub server_order: Vec<String>,
    pub skipped_servers: BTreeMap<String, String>,
}

impl LoadedConfig {
    pub fn snapshot_json(&self) -> Value {
        let servers: Vec<Value> = self
            .server_order
            .iter()
            .filter_map(|k| self.servers.get(k))
            .map(McpServerConfig::summary_json)
            .collect();
        json!({
            "config_error": self.config_error,
            "schema_mode": self.schema_mode,
            "discovery_interval_seconds": self.discovery_interval_seconds,
            "servers": servers,
        })
    }
}

pub fn clean_token(value: &str) -> String {
    let mut out = String::new();
    let mut last_under = false;
    for ch in value.trim().chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            if ch == '_' {
                if !out.is_empty() && !last_under {
                    out.push('_');
                    last_under = true;
                }
            } else {
                out.push(ch.to_ascii_lowercase());
                last_under = false;
            }
        } else if !out.is_empty() && !last_under {
            out.push('_');
            last_under = true;
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    if out.is_empty() {
        return String::from("tool");
    }
    if out.as_bytes()[0].is_ascii_digit() {
        out.insert(0, '_');
    }
    out
}

pub fn server_key_hash(raw_name: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_name.as_bytes());
    let digest = hasher.finalize();
    hex_encode(&digest[..8])
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0xf) as usize] as char);
    }
    out
}

/// Remove `//` line comments outside JSON strings (JSONC support).
pub fn strip_json_line_comments(text: &str) -> String {
    let mut lines: Vec<String> = Vec::new();
    for line in text.lines() {
        let chars: Vec<char> = line.chars().collect();
        let mut in_string = false;
        let mut escaped = false;
        let mut cut_at: Option<usize> = None;
        for i in 0..chars.len() {
            let ch = chars[i];
            if escaped {
                escaped = false;
                continue;
            }
            if ch == '\\' && in_string {
                escaped = true;
                continue;
            }
            if ch == '"' {
                in_string = !in_string;
                continue;
            }
            if !in_string && ch == '/' && i + 1 < chars.len() && chars[i + 1] == '/' {
                cut_at = Some(i);
                break;
            }
        }
        if let Some(idx) = cut_at {
            let prefix: String = chars[..idx].iter().collect();
            lines.push(prefix.trim_end().to_string());
        } else {
            lines.push(line.to_string());
        }
    }
    lines.join("\n")
}

/// Expand `$VAR` and `${VAR}` references using the process environment.
pub fn expand_env_vars(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'{' {
                if let Some(end_rel) = input[i + 2..].find('}') {
                    let var = &input[i + 2..i + 2 + end_rel];
                    if !var.is_empty()
                        && var
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    {
                        if let Ok(val) = std::env::var(var) {
                            out.push_str(&val);
                        } else {
                            out.push_str(&input[i..i + 2 + end_rel + 1]);
                        }
                        i = i + 2 + end_rel + 1;
                        continue;
                    }
                }
            } else if i + 1 < bytes.len()
                && (bytes[i + 1].is_ascii_alphabetic() || bytes[i + 1] == b'_')
            {
                let start = i + 1;
                let mut end = start + 1;
                while end < bytes.len()
                    && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_')
                {
                    end += 1;
                }
                let var = &input[start..end];
                if let Ok(val) = std::env::var(var) {
                    out.push_str(&val);
                } else {
                    out.push_str(&input[i..end]);
                }
                i = end;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

pub fn expand_tilde(raw: &str) -> PathBuf {
    let trimmed = raw.trim();
    if trimmed == "~"
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home);
    }
    if let Some(rest) = trimmed.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(trimmed)
}

/// Resolve config path: `AZO_MCP_CONFIG` -> `$AZO_PLUGIN_CONFIG_DIR/mcp_servers.json` -> `./mcp_servers.json`.
///
/// When `AZO_PLUGIN_CONFIG_DIR` is set, ALWAYS target `<AZO_PLUGIN_CONFIG_DIR>/mcp_servers.json`
/// so reads and `/config` writes never fall back to mutating `./mcp_servers.json` in CWD.
pub fn resolve_config_path() -> PathBuf {
    resolve_config_path_with_env(
        std::env::var("AZO_MCP_CONFIG").ok().as_deref(),
        std::env::var("AZO_PLUGIN_CONFIG_DIR").ok().as_deref(),
    )
}

fn resolve_config_path_with_env(
    mcp_config: Option<&str>,
    plugin_config_dir: Option<&str>,
) -> PathBuf {
    if let Some(env_path) = mcp_config {
        let trimmed = env_path.trim();
        if !trimmed.is_empty() {
            return expand_tilde(trimmed);
        }
    }
    if let Some(cfg_dir) = plugin_config_dir {
        let trimmed = cfg_dir.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed).join("mcp_servers.json");
        }
    }
    PathBuf::from("mcp_servers.json")
}

/// Simple POSIX-like shell splitter for command strings (`"npx -y foo"`).
pub fn split_shell_words(input: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut has_token = false;

    for ch in input.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
            has_token = true;
            continue;
        }
        if in_single {
            if ch == '\'' {
                in_single = false;
            } else {
                current.push(ch);
            }
            has_token = true;
            continue;
        }
        if in_double {
            if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            } else {
                current.push(ch);
            }
            has_token = true;
            continue;
        }
        match ch {
            '\\' => {
                escaped = true;
                has_token = true;
            }
            '\'' => {
                in_single = true;
                has_token = true;
            }
            '"' => {
                in_double = true;
                has_token = true;
            }
            c if c.is_whitespace() => {
                if has_token {
                    words.push(std::mem::take(&mut current));
                    has_token = false;
                }
            }
            c => {
                current.push(c);
                has_token = true;
            }
        }
    }
    if has_token {
        words.push(current);
    }
    words
}

fn parse_discovery_interval(raw: Option<&Value>) -> u64 {
    let Some(v) = raw else {
        return DEFAULT_DISCOVERY_POLL_SECONDS;
    };
    if v.is_null() {
        return DEFAULT_DISCOVERY_POLL_SECONDS;
    }
    if v.is_boolean() {
        return DEFAULT_DISCOVERY_POLL_SECONDS;
    }
    let Some(secs) = v.as_f64() else {
        return DEFAULT_DISCOVERY_POLL_SECONDS;
    };
    if !secs.is_finite() || secs < 0.0 {
        return DEFAULT_DISCOVERY_POLL_SECONDS;
    }
    if secs == 0.0 {
        return 0;
    }
    let rounded = secs.round() as u64;
    rounded.clamp(MIN_DISCOVERY_POLL_SECONDS, MAX_DISCOVERY_POLL_SECONDS)
}

fn parse_schema_mode(raw: Option<&Value>) -> String {
    if let Some(s) = raw.and_then(Value::as_str) {
        let lower = s.trim().to_ascii_lowercase();
        if lower == "native" || lower == "proxy" {
            return lower;
        }
    }
    String::from("proxy")
}

fn parse_env_map(raw: Option<&Value>) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    let Some(obj) = raw.and_then(Value::as_object) else {
        return env;
    };
    for (k, v) in obj {
        if v.is_null() {
            continue;
        }
        let s = match v {
            Value::String(st) => st.clone(),
            other => other.to_string(),
        };
        env.insert(k.clone(), expand_env_vars(&s));
    }
    env
}

fn parse_header_map(raw: Option<&Value>) -> Result<BTreeMap<String, String>, String> {
    let Some(v) = raw else {
        return Ok(BTreeMap::new());
    };
    if v.is_null() {
        return Ok(BTreeMap::new());
    }
    let Some(obj) = v.as_object() else {
        return Err(String::from("server headers must be an object"));
    };
    let mut headers = BTreeMap::new();
    for (raw_name, raw_val) in obj {
        let name = raw_name.trim();
        if name.is_empty() || name.contains('\r') || name.contains('\n') {
            return Err(String::from(
                "server header names must be non-empty and cannot contain newlines",
            ));
        }
        let lower = name.to_ascii_lowercase();
        if RESERVED_HTTP_HEADERS.contains(&lower.as_str()) {
            return Err(format!(
                "server header '{name}' is reserved and controlled by the MCP client"
            ));
        }
        if raw_val.is_null() {
            continue;
        }
        let val_str = match raw_val {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        let expanded = expand_env_vars(&val_str);
        if expanded.contains('\r') || expanded.contains('\n') {
            return Err(format!("server header '{name}' cannot contain newlines"));
        }
        headers.insert(name.to_string(), expanded);
    }
    Ok(headers)
}

fn normalize_http_url(raw: Option<&Value>) -> Result<String, String> {
    let raw_str = raw.and_then(Value::as_str).unwrap_or("").trim();
    let expanded = expand_env_vars(raw_str);
    let parsed = Url::parse(&expanded)
        .map_err(|_| String::from("HTTP MCP server url must be an absolute http(s) URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(String::from(
            "HTTP MCP server url must be an absolute http(s) URL",
        ));
    }
    Ok(expanded)
}

fn normalize_command(
    raw_command: Option<&Value>,
    raw_args: Option<&Value>,
) -> Result<(String, Vec<String>), String> {
    let (command, mut args) = match raw_command {
        Some(Value::Array(arr)) => {
            let parts: Vec<String> = arr
                .iter()
                .filter_map(|v| match v {
                    Value::String(s) if !s.is_empty() => Some(s.clone()),
                    _ => None,
                })
                .collect();
            if parts.is_empty() {
                return Err(String::from("server command list is empty"));
            }
            (parts[0].clone(), parts[1..].to_vec())
        }
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(String::from("server command is required"));
            }
            let split = split_shell_words(trimmed);
            if split.is_empty() {
                (trimmed.to_string(), Vec::new())
            } else {
                (split[0].clone(), split[1..].to_vec())
            }
        }
        _ => return Err(String::from("server command is required")),
    };

    match raw_args {
        None | Some(Value::Null) => {}
        Some(Value::Array(arr)) => {
            for item in arr {
                match item {
                    Value::String(s) => args.push(s.clone()),
                    other => args.push(other.to_string()),
                }
            }
        }
        Some(Value::String(s)) => {
            if !s.trim().is_empty() {
                args.extend(split_shell_words(s));
            }
        }
        _ => return Err(String::from("server args must be a list or string")),
    }

    Ok((command, args))
}

pub fn load_config_document(path: &Path) -> Result<Map<String, Value>, String> {
    if !path.exists() {
        return Ok(Map::new());
    }
    let text = fs::read_to_string(path)
        .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    if text.trim().is_empty() {
        return Err(format!(
            "MCP config {} is empty; repair the file and reload.",
            path.display()
        ));
    }
    let stripped = strip_json_line_comments(&text);
    let parsed: Value = serde_json::from_str(&stripped)
        .map_err(|e| format!("invalid JSON in {}: {e}", path.display()))?;
    match parsed {
        Value::Object(map) => Ok(map),
        _ => Err(format!(
            "MCP config {} must contain a JSON object.",
            path.display()
        )),
    }
}

pub fn normalize_config_doc(doc: &Map<String, Value>) -> Result<LoadedConfig, String> {
    let raw_servers_val = doc.get("mcpServers").or_else(|| doc.get("servers"));
    let raw_servers = match raw_servers_val {
        None | Some(Value::Null) => None,
        Some(Value::Object(map)) => Some(map),
        Some(_) => {
            return Err(String::from(
                "MCP config must contain an object at mcpServers or servers.",
            ));
        }
    };

    let schema_mode = parse_schema_mode(doc.get("schema_mode"));
    let discovery_interval_seconds =
        parse_discovery_interval(doc.get("discovery_interval_seconds"));

    let mut servers = BTreeMap::new();
    let mut server_order = Vec::new();
    let mut skipped_servers = BTreeMap::new();

    if let Some(map) = raw_servers {
        for (raw_name, raw_entry) in map {
            let Some(entry) = raw_entry.as_object() else {
                eprintln!("[azo-mcp-driver] skipping invalid server '{raw_name}': server entry must be an object");
                skipped_servers.insert(
                    raw_name.clone(),
                    String::from("server entry must be an object"),
                );
                continue;
            };
            match parse_server_entry(raw_name, entry) {
                Ok(cfg) => {
                    let clean = cfg.name.clone();
                    if !servers.contains_key(&clean) {
                        server_order.push(clean.clone());
                    }
                    servers.insert(clean, cfg);
                }
                Err(e) => {
                    eprintln!("[azo-mcp-driver] skipping invalid server '{raw_name}': {e}");
                    skipped_servers.insert(raw_name.clone(), e);
                }
            }
        }
    }

    Ok(LoadedConfig {
        config_error: None,
        schema_mode,
        discovery_interval_seconds,
        servers,
        server_order,
        skipped_servers,
    })
}

pub fn parse_server_entry(
    raw_name: &str,
    entry: &Map<String, Value>,
) -> Result<McpServerConfig, String> {
    let name = clean_token(raw_name);
    let key_hash = server_key_hash(raw_name);

    let raw_transport = entry
        .get("type")
        .or_else(|| entry.get("transport"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();

    let effective_transport = if raw_transport.is_empty()
        && entry.get("url").is_some_and(|v| !v.is_null())
        && entry.get("command").is_none()
    {
        "http"
    } else {
        raw_transport.as_str()
    };

    let (transport, command, args, url, headers, verify_ssl, ca_file) = match effective_transport {
        "http" | "streamable-http" | "streamable_http" => {
            let url = normalize_http_url(entry.get("url"))?;
            let headers = parse_header_map(entry.get("headers"))?;
            let verify_ssl = match entry.get("verify_ssl").or_else(|| entry.get("tls_verify")) {
                None | Some(Value::Null) => true,
                Some(Value::Bool(b)) => *b,
                Some(_) => return Err(String::from("HTTP verify_ssl must be a boolean")),
            };
            let raw_ca = entry
                .get("ca_file")
                .or_else(|| entry.get("tls_ca_file"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let ca_file = raw_ca.map(|s| {
                expand_tilde(&expand_env_vars(s))
                    .to_string_lossy()
                    .into_owned()
            });
            if !verify_ssl && ca_file.is_some() {
                return Err(String::from(
                    "HTTP ca_file cannot be combined with verify_ssl=false",
                ));
            }
            (
                TransportKind::Http,
                None,
                Vec::new(),
                Some(url),
                headers,
                verify_ssl,
                ca_file,
            )
        }
        "stdio" | "" => {
            let (cmd, cmd_args) = normalize_command(entry.get("command"), entry.get("args"))?;
            (
                TransportKind::Stdio,
                Some(cmd),
                cmd_args,
                None,
                BTreeMap::new(),
                true,
                None,
            )
        }
        "sse" => {
            return Err(String::from(
                "legacy SSE MCP transport is not supported; use Streamable HTTP (type=\"http\")",
            ));
        }
        other => {
            return Err(format!("unsupported MCP transport '{other}'"));
        }
    };

    let cwd = entry
        .get("cwd")
        .and_then(Value::as_str)
        .map(|s| expand_tilde(&expand_env_vars(s)).to_string_lossy().into_owned());

    let timeout_raw = entry
        .get("timeout_seconds")
        .or_else(|| entry.get("timeout"))
        .and_then(Value::as_f64)
        .unwrap_or(DEFAULT_TIMEOUT_SECONDS);
    let timeout_seconds = if timeout_raw.is_finite() {
        timeout_raw.clamp(1.0, MAX_SERVER_TIMEOUT_SECONDS)
    } else {
        DEFAULT_TIMEOUT_SECONDS
    };

    let enabled = entry.get("enabled").and_then(Value::as_bool).unwrap_or(true);

    let tool_prefix = entry
        .get("tool_prefix")
        .or_else(|| entry.get("prefix"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    Ok(McpServerConfig {
        raw_name: raw_name.to_string(),
        name,
        key_hash,
        transport,
        command,
        args,
        env: parse_env_map(entry.get("env")),
        cwd,
        url,
        headers,
        verify_ssl,
        ca_file,
        enabled,
        timeout_seconds,
        tool_prefix,
    })
}

pub fn load_config(path: &Path) -> LoadedConfig {
    match load_config_document(path).and_then(|doc| normalize_config_doc(&doc)) {
        Ok(cfg) => cfg,
        Err(err) => LoadedConfig {
            config_error: Some(err),
            schema_mode: String::from("proxy"),
            discovery_interval_seconds: DEFAULT_DISCOVERY_POLL_SECONDS,
            servers: BTreeMap::new(),
            server_order: Vec::new(),
            skipped_servers: BTreeMap::new(),
        },
    }
}

/// Atomically mutate a setting in `mcp_servers.json`, preserving all unrelated fields.
/// Uses an advisory file lock alongside atomic temp-file rename to protect concurrent writers.
pub fn update_config_atomic(
    path: &Path,
    wire_key: &str,
    value: &Value,
) -> Result<LoadedConfig, (String, String)> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .map_err(|e| (String::from("setter_failed"), format!("mkdir failed: {e}")))?;
    }

    let lock_name = format!(
        ".{}.lock",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("mcp_servers.json")
    );
    let lock_path = path.with_file_name(lock_name);
    let _lock_file = match fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
    {
        Ok(file) => {
            let _ = file.lock();
            Some(file)
        }
        Err(_) => None,
    };

    let mut doc = load_config_document(path)
        .map_err(|e| (String::from("config_error"), e))?;

    if wire_key == "mcp.schema_mode" {
        let Some(mode) = value.as_str().filter(|s| *s == "proxy" || *s == "native") else {
            return Err((
                String::from("invalid_value"),
                String::from("MCP schema_mode must be 'proxy' or 'native'."),
            ));
        };
        doc.insert(String::from("schema_mode"), Value::String(mode.to_string()));
    } else if wire_key == "mcp.discovery_interval_seconds" {
        let Some(n) = value
            .as_i64()
            .filter(|&v| v == 0 || (10..=3600).contains(&v))
        else {
            return Err((
                String::from("invalid_value"),
                String::from(
                    "MCP discovery interval must be 0 (disabled) or integer seconds between 10 and 3600.",
                ),
            ));
        };
        doc.insert(
            String::from("discovery_interval_seconds"),
            Value::Number(serde_json::Number::from(n)),
        );
    } else if let Some(rest) = wire_key.strip_prefix("mcp.server_")
        && let Some((target_hash, field)) = rest.split_once('.')
    {
        let servers_key = if doc.contains_key("mcpServers") {
            "mcpServers"
        } else if doc.contains_key("servers") {
            "servers"
        } else {
            return Err((
                String::from("setter_failed"),
                String::from("MCP server configuration changed; reload settings."),
            ));
        };
        let Some(servers_obj) = doc.get_mut(servers_key).and_then(Value::as_object_mut) else {
            return Err((
                String::from("setter_failed"),
                String::from("MCP server configuration changed; reload settings."),
            ));
        };
        let matched_raw_name = servers_obj
            .keys()
            .find(|raw_name| server_key_hash(raw_name) == target_hash)
            .cloned()
            .ok_or_else(|| {
                (
                    String::from("setter_failed"),
                    String::from("MCP server configuration changed; reload settings."),
                )
            })?;
        let Some(entry_obj) = servers_obj
            .get_mut(&matched_raw_name)
            .and_then(Value::as_object_mut)
        else {
            return Err((
                String::from("setter_failed"),
                String::from("MCP server configuration changed; reload settings."),
            ));
        };

        match field {
            "enabled" => {
                let Some(b) = value.as_bool() else {
                    return Err((
                        String::from("invalid_value"),
                        String::from("MCP enabled must be a boolean."),
                    ));
                };
                entry_obj.insert(String::from("enabled"), Value::Bool(b));
            }
            "timeout_seconds" => {
                let Some(n) = value.as_i64().filter(|&v| (1..=600).contains(&v)) else {
                    return Err((
                        String::from("invalid_value"),
                        String::from("MCP timeout must be integer seconds between 1 and 600."),
                    ));
                };
                let target_field = if !entry_obj.contains_key("timeout_seconds")
                    && entry_obj.contains_key("timeout")
                {
                    "timeout"
                } else {
                    "timeout_seconds"
                };
                entry_obj.insert(
                    String::from(target_field),
                    Value::Number(serde_json::Number::from(n)),
                );
            }
            _ => {
                return Err((
                    String::from("unknown_setting"),
                    format!("unknown MCP setting '{wire_key}'"),
                ));
            }
        }
    } else {
        return Err((
            String::from("unknown_setting"),
            format!("unknown MCP setting '{wire_key}'"),
        ));
    }

    // Validate before persisting!
    let updated =
        normalize_config_doc(&doc).map_err(|e| (String::from("invalid_value"), e))?;

    // Atomic write-rename
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .map_err(|e| (String::from("setter_failed"), format!("mkdir failed: {e}")))?;
    }
    let serialized = serde_json::to_string_pretty(&Value::Object(doc))
        .map_err(|e| (String::from("setter_failed"), format!("serialize failed: {e}")))?;
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.tmp.{}.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("mcp_servers.json"),
        std::process::id(),
        seq
    );
    let tmp_path = path.with_file_name(tmp_name);
    fs::write(&tmp_path, format!("{serialized}\n"))
        .map_err(|e| (String::from("setter_failed"), format!("write temp config failed: {e}")))?;
    if let Err(e) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err((
            String::from("setter_failed"),
            format!("atomic rename failed: {e}"),
        ));
    }

    Ok(updated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_jsonc_preserves_urls_in_strings() {
        let input = r#"{
  // top comment
  "mcpServers": {
    "remote": {
      "type": "http", // inline comment
      "url": "https://example.com//mcp/v1"
    }
  }
}"#;
        let stripped = strip_json_line_comments(input);
        let parsed: Value = serde_json::from_str(&stripped).unwrap();
        assert_eq!(
            parsed["mcpServers"]["remote"]["url"],
            "https://example.com//mcp/v1"
        );
    }

    #[test]
    fn rejects_legacy_sse_and_reserved_headers() {
        let sse_entry: Map<String, Value> =
            serde_json::from_str(r#"{"type":"sse","url":"http://127.0.0.1:9999"}"#).unwrap();
        let err = parse_server_entry("old", &sse_entry).unwrap_err();
        assert!(err.contains("legacy SSE"));

        let bad_hdr: Map<String, Value> = serde_json::from_str(
            r#"{"type":"http","url":"http://127.0.0.1:9999","headers":{"Mcp-Session-Id":"hack"}}"#,
        )
        .unwrap();
        let err = parse_server_entry("hdr", &bad_hdr).unwrap_err();
        assert!(err.contains("reserved"));

        let crlf_hdr: Map<String, Value> = serde_json::from_str(
            r#"{"type":"http","url":"http://127.0.0.1:9999","headers":{"X-Test":"a\r\nb"}}"#,
        )
        .unwrap();
        let err = parse_server_entry("crlf", &crlf_hdr).unwrap_err();
        assert!(err.contains("newlines"));
    }

    #[test]
    fn atomic_update_preserves_unrelated_fields() {
        let dir = std::env::temp_dir().join(format!("azo_mcp_cfg_test_{}", std::process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("mcp_servers.json");
        fs::write(
            &path,
            r#"{
  "custom_extra": 42,
  "mcpServers": {
    "demo": {
      "command": "echo",
      "args": ["hi"],
      "timeout_seconds": 30,
      "custom_server_field": "keep"
    }
  }
}"#,
        )
        .unwrap();

        let hash = server_key_hash("demo");
        let updated = update_config_atomic(
            &path,
            &format!("mcp.server_{hash}.timeout_seconds"),
            &json!(45),
        )
        .unwrap();
        assert_eq!(updated.servers["demo"].timeout_seconds, 45.0);

        let raw: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(raw["custom_extra"], 42);
        assert_eq!(raw["mcpServers"]["demo"]["custom_server_field"], "keep");
        assert_eq!(raw["mcpServers"]["demo"]["timeout_seconds"], 45);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_sse_server_is_skipped_per_server_without_discarding_valid_servers() {
        let doc: Map<String, Value> = serde_json::from_str(
            r#"{
  "schema_mode": "native",
  "discovery_interval_seconds": 60,
  "mcpServers": {
    "legacy_sse": {
      "type": "sse",
      "url": "http://127.0.0.1:9999/sse"
    },
    "good_stdio": {
      "command": "echo",
      "args": ["hello"]
    }
  }
}"#,
        )
        .unwrap();
        let cfg = normalize_config_doc(&doc).expect("config with one legacy SSE server should load");
        assert!(cfg.config_error.is_none());
        assert_eq!(cfg.schema_mode, "native");
        assert_eq!(cfg.discovery_interval_seconds, 60);
        assert_eq!(cfg.servers.len(), 1);
        assert!(cfg.servers.contains_key("good_stdio"));
        assert!(!cfg.servers.contains_key("legacy_sse"));
        assert!(
            cfg.skipped_servers
                .get("legacy_sse")
                .is_some_and(|r| r.contains("legacy SSE"))
        );
    }

    #[test]
    fn resolve_config_path_always_targets_plugin_config_dir_when_set() {
        let p = resolve_config_path_with_env(None, Some("/tmp/nonexistent-azo-plugin-cfg-dir"));
        assert_eq!(
            p,
            PathBuf::from("/tmp/nonexistent-azo-plugin-cfg-dir/mcp_servers.json")
        );
        let explicit = resolve_config_path_with_env(
            Some("/custom/mcp.json"),
            Some("/tmp/nonexistent-azo-plugin-cfg-dir"),
        );
        assert_eq!(explicit, PathBuf::from("/custom/mcp.json"));
    }
}
