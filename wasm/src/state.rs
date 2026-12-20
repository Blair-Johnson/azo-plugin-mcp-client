use std::collections::BTreeMap;

use azo_plugin_sdk::{JsonValue, json_i64, json_obj, json_str, json_u64, state_get_json, state_put_json};

pub const SLICE_STATE: &str = "mcp.state";
pub const SLICE_RUNTIME: &str = "mcp.runtime";
pub const SLICE_CATALOG: &str = "mcp.catalog";

pub const DEFAULT_DISCOVERY_INTERVAL_SECONDS: u64 = 120;
pub const DEFAULT_CALL_WAIT_MS: u64 = 15_000;

pub const RESERVED_CONTROL_NAMES: &[&str] = &[
    "mcp_status",
    "mcp_list_tools",
    "mcp_enable_tool",
    "mcp_tool_schema",
    "mcp_call_tool",
    "mcp_virtual_tool_router",
];

pub fn is_reserved_control_name(name: &str) -> bool {
    RESERVED_CONTROL_NAMES.contains(&name)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaDumpRec {
    pub node_id: String,
    pub hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpState {
    pub v: u32,
    pub enabled_tools: Vec<String>,
    pub schema_dumps: BTreeMap<String, SchemaDumpRec>,
}

impl Default for McpState {
    fn default() -> Self {
        Self {
            v: 1,
            enabled_tools: Vec::new(),
            schema_dumps: BTreeMap::new(),
        }
    }
}

impl McpState {
    pub fn load() -> Self {
        state_get_json(SLICE_STATE)
            .map(|v| Self::from_json(&v))
            .unwrap_or_default()
    }

    pub fn save(&self) {
        let _ = state_put_json(SLICE_STATE, &self.to_json());
    }

    pub fn to_json(&self) -> JsonValue {
        let mut dumps = BTreeMap::new();
        for (k, rec) in &self.schema_dumps {
            dumps.insert(
                k.clone(),
                json_obj([
                    ("node_id", json_str(&rec.node_id)),
                    ("hash", json_str(&rec.hash)),
                ]),
            );
        }
        json_obj([
            ("v", json_u64(u64::from(self.v))),
            (
                "enabled_tools",
                JsonValue::Array(self.enabled_tools.iter().map(|s| json_str(s)).collect()),
            ),
            ("schema_dumps", JsonValue::Object(dumps)),
        ])
    }

    pub fn from_json(v: &JsonValue) -> Self {
        let mut st = Self::default();
        let Some(obj) = v.as_object() else {
            return st;
        };
        if let Some(ver) = obj.get("v").and_then(JsonValue::as_u64) {
            st.v = ver as u32;
        }
        if let Some(arr) = obj.get("enabled_tools").and_then(JsonValue::as_array) {
            let mut names: Vec<String> = arr
                .iter()
                .filter_map(JsonValue::as_str)
                .filter(|s| !s.is_empty() && !is_reserved_control_name(s))
                .map(String::from)
                .collect();
            names.sort();
            names.dedup();
            st.enabled_tools = names;
        }
        if let Some(dumps) = obj.get("schema_dumps").and_then(JsonValue::as_object) {
            for (k, val) in dumps {
                if let (Some(node_id), Some(hash)) = (
                    val.get("node_id").and_then(JsonValue::as_str),
                    val.get("hash").and_then(JsonValue::as_str),
                ) {
                    st.schema_dumps.insert(
                        k.clone(),
                        SchemaDumpRec {
                            node_id: node_id.to_string(),
                            hash: hash.to_string(),
                        },
                    );
                }
            }
        }
        st
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerConfigSummary {
    pub raw_name: String,
    pub name: String,
    pub key_hash: String,
    pub transport: String,
    pub enabled: bool,
    pub timeout_seconds: u64,
}

impl ServerConfigSummary {
    pub fn to_json(&self) -> JsonValue {
        json_obj([
            ("raw_name", json_str(&self.raw_name)),
            ("name", json_str(&self.name)),
            ("key_hash", json_str(&self.key_hash)),
            ("transport", json_str(&self.transport)),
            ("enabled", JsonValue::Bool(self.enabled)),
            ("timeout_seconds", json_u64(self.timeout_seconds)),
        ])
    }

    pub fn from_json(v: &JsonValue) -> Option<Self> {
        let obj = v.as_object()?;
        Some(Self {
            raw_name: obj.get("raw_name")?.as_str()?.to_string(),
            name: obj.get("name")?.as_str()?.to_string(),
            key_hash: obj.get("key_hash")?.as_str()?.to_string(),
            transport: obj
                .get("transport")
                .and_then(JsonValue::as_str)
                .unwrap_or("stdio")
                .to_string(),
            enabled: obj
                .get("enabled")
                .and_then(JsonValue::as_bool)
                .unwrap_or(true),
            timeout_seconds: obj
                .get("timeout_seconds")
                .and_then(JsonValue::as_u64)
                .unwrap_or(15),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveCall {
    pub op_id: String,
    pub timer_op_id: Option<String>,
    pub owner: String, // "coordinator" or "virtual_router"
    pub batch_id: String,
    pub assistant_node_id: String,
    pub call_id: String,
    pub call_index: usize,
    pub tool_name: String,
    pub args: JsonValue,
    pub phase: String, // "init" or "exec"
    pub virtual_name: Option<String>,
}

impl ActiveCall {
    pub fn to_json(&self) -> JsonValue {
        let mut map = BTreeMap::new();
        map.insert("op_id".into(), json_str(&self.op_id));
        if let Some(ref t) = self.timer_op_id {
            map.insert("timer_op_id".into(), json_str(t));
        }
        map.insert("owner".into(), json_str(&self.owner));
        map.insert("batch_id".into(), json_str(&self.batch_id));
        map.insert("assistant_node_id".into(), json_str(&self.assistant_node_id));
        map.insert("call_id".into(), json_str(&self.call_id));
        map.insert("call_index".into(), json_u64(self.call_index as u64));
        map.insert("tool_name".into(), json_str(&self.tool_name));
        map.insert("args".into(), self.args.clone());
        map.insert("phase".into(), json_str(&self.phase));
        if let Some(ref vn) = self.virtual_name {
            map.insert("virtual_name".into(), json_str(vn));
        }
        JsonValue::Object(map)
    }

    pub fn from_json(v: &JsonValue) -> Option<Self> {
        let obj = v.as_object()?;
        Some(Self {
            op_id: obj.get("op_id")?.as_str()?.to_string(),
            timer_op_id: obj
                .get("timer_op_id")
                .and_then(JsonValue::as_str)
                .map(String::from),
            owner: obj
                .get("owner")
                .and_then(JsonValue::as_str)
                .unwrap_or("coordinator")
                .to_string(),
            batch_id: obj.get("batch_id")?.as_str()?.to_string(),
            assistant_node_id: obj
                .get("assistant_node_id")
                .and_then(JsonValue::as_str)
                .unwrap_or("")
                .to_string(),
            call_id: obj.get("call_id")?.as_str()?.to_string(),
            call_index: obj.get("call_index")?.as_u64()? as usize,
            tool_name: obj.get("tool_name")?.as_str()?.to_string(),
            args: obj
                .get("args")
                .cloned()
                .unwrap_or_else(|| JsonValue::Object(BTreeMap::new())),
            phase: obj
                .get("phase")
                .and_then(JsonValue::as_str)
                .unwrap_or("exec")
                .to_string(),
            virtual_name: obj
                .get("virtual_name")
                .and_then(JsonValue::as_str)
                .map(String::from),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DetachedOp {
    pub tool_name: String,
    pub args: JsonValue,
    pub phase: String,
    pub schema_mode: String,
    pub virtual_name: Option<String>,
    pub invocation_id: String,
}

impl DetachedOp {
    pub fn to_json(&self) -> JsonValue {
        let mut map = BTreeMap::new();
        map.insert("tool_name".into(), json_str(&self.tool_name));
        map.insert("args".into(), self.args.clone());
        map.insert("phase".into(), json_str(&self.phase));
        map.insert("schema_mode".into(), json_str(&self.schema_mode));
        if let Some(ref vn) = self.virtual_name {
            map.insert("virtual_name".into(), json_str(vn));
        }
        map.insert("invocation_id".into(), json_str(&self.invocation_id));
        JsonValue::Object(map)
    }

    pub fn from_json(v: &JsonValue) -> Option<Self> {
        let obj = v.as_object()?;
        Some(Self {
            tool_name: obj.get("tool_name")?.as_str()?.to_string(),
            args: obj
                .get("args")
                .cloned()
                .unwrap_or_else(|| JsonValue::Object(BTreeMap::new())),
            phase: obj
                .get("phase")
                .and_then(JsonValue::as_str)
                .unwrap_or("exec")
                .to_string(),
            schema_mode: obj
                .get("schema_mode")
                .and_then(JsonValue::as_str)
                .unwrap_or("proxy")
                .to_string(),
            virtual_name: obj
                .get("virtual_name")
                .and_then(JsonValue::as_str)
                .map(String::from),
            invocation_id: obj.get("invocation_id")?.as_str()?.to_string(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingSettingWrite {
    pub request_id: String,
    pub wire_key: String,
}

impl PendingSettingWrite {
    pub fn to_json(&self) -> JsonValue {
        json_obj([
            ("request_id", json_str(&self.request_id)),
            ("wire_key", json_str(&self.wire_key)),
        ])
    }

    pub fn from_json(v: &JsonValue) -> Option<Self> {
        let obj = v.as_object()?;
        Some(Self {
            request_id: obj.get("request_id")?.as_str()?.to_string(),
            wire_key: obj.get("wire_key")?.as_str()?.to_string(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpRuntime {
    pub config_loaded: bool,
    pub config_error: Option<String>,
    pub configured_schema_mode: String,
    pub effective_schema_mode: String,
    pub schema_mode_latched: bool,
    pub discovery_interval_seconds: u64,
    pub servers: Vec<ServerConfigSummary>,
    pub initialized: bool,
    pub stopping: bool,
    pub next_invocation_id: u64,
    pub active_calls: Vec<ActiveCall>,
    pub detached_ops: BTreeMap<String, DetachedOp>,
    pub pending_setting_writes: BTreeMap<String, PendingSettingWrite>,
    pub pending_reload_ops: Vec<String>,
    pub startup_sync_op_id: Option<String>,
}

impl Default for McpRuntime {
    fn default() -> Self {
        Self {
            config_loaded: false,
            config_error: None,
            configured_schema_mode: String::from("proxy"),
            effective_schema_mode: String::from("proxy"),
            schema_mode_latched: false,
            discovery_interval_seconds: DEFAULT_DISCOVERY_INTERVAL_SECONDS,
            servers: Vec::new(),
            initialized: false,
            stopping: false,
            next_invocation_id: 1,
            active_calls: Vec::new(),
            detached_ops: BTreeMap::new(),
            pending_setting_writes: BTreeMap::new(),
            pending_reload_ops: Vec::new(),
            startup_sync_op_id: None,
        }
    }
}

impl McpRuntime {
    pub fn load() -> Self {
        state_get_json(SLICE_RUNTIME)
            .map(|v| Self::from_json(&v))
            .unwrap_or_default()
    }

    pub fn save(&self) {
        let _ = state_put_json(SLICE_RUNTIME, &self.to_json());
    }

    pub fn alloc_invocation_id(&mut self) -> String {
        let id = format!("mcp_{}", self.next_invocation_id);
        self.next_invocation_id = self.next_invocation_id.saturating_add(1);
        id
    }

    pub fn apply_config_snapshot(&mut self, v: &JsonValue) {
        let Some(obj) = v.as_object() else {
            return;
        };
        self.config_loaded = true;
        self.config_error = obj
            .get("config_error")
            .and_then(JsonValue::as_str)
            .filter(|s| !s.is_empty())
            .map(String::from);
        if let Some(mode) = obj.get("schema_mode").and_then(JsonValue::as_str)
            && (mode == "proxy" || mode == "native")
        {
            self.configured_schema_mode = mode.to_string();
        }
        if !self.schema_mode_latched {
            self.effective_schema_mode = self.configured_schema_mode.clone();
            self.schema_mode_latched = true;
        }
        if let Some(interval) = obj
            .get("discovery_interval_seconds")
            .and_then(JsonValue::as_u64)
        {
            self.discovery_interval_seconds = interval;
        }
        if let Some(arr) = obj.get("servers").and_then(JsonValue::as_array) {
            self.servers = arr
                .iter()
                .filter_map(ServerConfigSummary::from_json)
                .collect();
        }
    }

    pub fn to_json(&self) -> JsonValue {
        let mut map = BTreeMap::new();
        map.insert("config_loaded".into(), JsonValue::Bool(self.config_loaded));
        if let Some(ref e) = self.config_error {
            map.insert("config_error".into(), json_str(e));
        }
        map.insert(
            "configured_schema_mode".into(),
            json_str(&self.configured_schema_mode),
        );
        map.insert(
            "effective_schema_mode".into(),
            json_str(&self.effective_schema_mode),
        );
        map.insert(
            "schema_mode_latched".into(),
            JsonValue::Bool(self.schema_mode_latched),
        );
        map.insert(
            "discovery_interval_seconds".into(),
            json_u64(self.discovery_interval_seconds),
        );
        map.insert(
            "servers".into(),
            JsonValue::Array(self.servers.iter().map(ServerConfigSummary::to_json).collect()),
        );
        map.insert("initialized".into(), JsonValue::Bool(self.initialized));
        map.insert("stopping".into(), JsonValue::Bool(self.stopping));
        map.insert(
            "next_invocation_id".into(),
            json_u64(self.next_invocation_id),
        );
        map.insert(
            "active_calls".into(),
            JsonValue::Array(self.active_calls.iter().map(ActiveCall::to_json).collect()),
        );
        let mut det = BTreeMap::new();
        for (k, d) in &self.detached_ops {
            det.insert(k.clone(), d.to_json());
        }
        map.insert("detached_ops".into(), JsonValue::Object(det));
        let mut psw = BTreeMap::new();
        for (k, w) in &self.pending_setting_writes {
            psw.insert(k.clone(), w.to_json());
        }
        map.insert("pending_setting_writes".into(), JsonValue::Object(psw));
        map.insert(
            "pending_reload_ops".into(),
            JsonValue::Array(self.pending_reload_ops.iter().map(|s| json_str(s)).collect()),
        );
        if let Some(ref sid) = self.startup_sync_op_id {
            map.insert("startup_sync_op_id".into(), json_str(sid));
        }
        JsonValue::Object(map)
    }

    pub fn from_json(v: &JsonValue) -> Self {
        let mut rt = Self::default();
        let Some(obj) = v.as_object() else {
            return rt;
        };
        rt.config_loaded = obj
            .get("config_loaded")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        rt.config_error = obj
            .get("config_error")
            .and_then(JsonValue::as_str)
            .map(String::from);
        if let Some(sm) = obj
            .get("configured_schema_mode")
            .or_else(|| obj.get("schema_mode"))
            .and_then(JsonValue::as_str)
        {
            rt.configured_schema_mode = sm.to_string();
        }
        if let Some(esm) = obj
            .get("effective_schema_mode")
            .or_else(|| obj.get("schema_mode"))
            .and_then(JsonValue::as_str)
        {
            rt.effective_schema_mode = esm.to_string();
        }
        rt.schema_mode_latched = obj
            .get("schema_mode_latched")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        if let Some(iv) = obj
            .get("discovery_interval_seconds")
            .and_then(JsonValue::as_u64)
        {
            rt.discovery_interval_seconds = iv;
        }
        if let Some(arr) = obj.get("servers").and_then(JsonValue::as_array) {
            rt.servers = arr
                .iter()
                .filter_map(ServerConfigSummary::from_json)
                .collect();
        }
        rt.initialized = obj
            .get("initialized")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        rt.stopping = obj
            .get("stopping")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        if let Some(nid) = obj.get("next_invocation_id").and_then(JsonValue::as_u64) {
            rt.next_invocation_id = nid.max(1);
        }
        if let Some(arr) = obj.get("active_calls").and_then(JsonValue::as_array) {
            rt.active_calls = arr.iter().filter_map(ActiveCall::from_json).collect();
        }
        if let Some(det) = obj.get("detached_ops").and_then(JsonValue::as_object) {
            for (k, val) in det {
                if let Some(d) = DetachedOp::from_json(val) {
                    rt.detached_ops.insert(k.clone(), d);
                }
            }
        }
        if let Some(psw) = obj
            .get("pending_setting_writes")
            .and_then(JsonValue::as_object)
        {
            for (k, val) in psw {
                if let Some(w) = PendingSettingWrite::from_json(val) {
                    rt.pending_setting_writes.insert(k.clone(), w);
                }
            }
        }
        if let Some(arr) = obj.get("pending_reload_ops").and_then(JsonValue::as_array) {
            rt.pending_reload_ops = arr
                .iter()
                .filter_map(JsonValue::as_str)
                .map(String::from)
                .collect();
        }
        rt.startup_sync_op_id = obj
            .get("startup_sync_op_id")
            .and_then(JsonValue::as_str)
            .map(String::from);
        rt
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VirtualToolEntry {
    pub virtual_name: String,
    pub server_name: String,
    pub tool_name: String,
    pub description: String,
    pub parameters: JsonValue,
}

impl VirtualToolEntry {
    pub fn to_json(&self) -> JsonValue {
        json_obj([
            ("virtual_name", json_str(&self.virtual_name)),
            ("server_name", json_str(&self.server_name)),
            ("tool_name", json_str(&self.tool_name)),
            ("description", json_str(&self.description)),
            ("parameters", self.parameters.clone()),
        ])
    }

    pub fn from_json(v: &JsonValue) -> Option<Self> {
        let obj = v.as_object()?;
        let virtual_name = obj.get("virtual_name")?.as_str()?.to_string();
        let server_name = obj.get("server_name")?.as_str()?.to_string();
        let tool_name = obj.get("tool_name")?.as_str()?.to_string();
        let description = obj
            .get("description")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_string();
        let parameters = obj.get("parameters").cloned().unwrap_or_else(|| {
            json_obj([
                ("type", json_str("object")),
                ("properties", JsonValue::Object(BTreeMap::new())),
            ])
        });
        Some(Self {
            virtual_name,
            server_name,
            tool_name,
            description,
            parameters,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct McpCatalog {
    pub tools: BTreeMap<String, VirtualToolEntry>,
}

impl McpCatalog {
    pub fn load() -> Self {
        state_get_json(SLICE_CATALOG)
            .map(|v| Self::from_json(&v))
            .unwrap_or_default()
    }

    pub fn save(&self) {
        let _ = state_put_json(SLICE_CATALOG, &self.to_json());
    }

    pub fn update_from_wire_array(&mut self, arr: &[JsonValue]) {
        self.tools.clear();
        for item in arr {
            if let Some(entry) = VirtualToolEntry::from_json(item) {
                self.tools.insert(entry.virtual_name.clone(), entry);
            }
        }
    }

    pub fn to_json(&self) -> JsonValue {
        let mut map = BTreeMap::new();
        for (k, entry) in &self.tools {
            map.insert(k.clone(), entry.to_json());
        }
        json_obj([("tools", JsonValue::Object(map))])
    }

    pub fn from_json(v: &JsonValue) -> Self {
        let mut cat = Self::default();
        if let Some(tools) = v.get("tools").and_then(JsonValue::as_object) {
            for (k, val) in tools {
                if let Some(entry) = VirtualToolEntry::from_json(val) {
                    cat.tools.insert(k.clone(), entry);
                }
            }
        }
        cat
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredAttachment {
    pub digest: String,
    pub mime_type: String,
    pub filename: Option<String>,
    pub size_bytes: u64,
    pub source_path: Option<String>,
}

impl StoredAttachment {
    pub fn from_json(v: &JsonValue) -> Option<Self> {
        let obj = v.as_object()?;
        Some(Self {
            digest: obj.get("digest")?.as_str()?.to_string(),
            mime_type: obj.get("mime_type")?.as_str()?.to_string(),
            filename: obj
                .get("filename")
                .and_then(JsonValue::as_str)
                .filter(|s| !s.is_empty())
                .map(String::from),
            size_bytes: obj.get("size_bytes").and_then(JsonValue::as_u64).unwrap_or(0),
            source_path: obj
                .get("source_path")
                .and_then(JsonValue::as_str)
                .filter(|s| !s.is_empty())
                .map(String::from),
        })
    }

    pub fn to_register_payload(&self) -> JsonValue {
        let mut map = BTreeMap::new();
        map.insert("digest".into(), json_str(&self.digest));
        map.insert("mime_type".into(), json_str(&self.mime_type));
        if let Some(ref f) = self.filename {
            map.insert("filename".into(), json_str(f));
        }
        map.insert("size_bytes".into(), json_u64(self.size_bytes));
        if let Some(ref sp) = self.source_path {
            map.insert("source_path".into(), json_str(sp));
        }
        JsonValue::Object(map)
    }

    pub fn to_media_part(&self) -> JsonValue {
        let mut map = BTreeMap::new();
        map.insert("kind".into(), json_str("media"));
        map.insert("mime_type".into(), json_str(&self.mime_type));
        map.insert(
            "source".into(),
            json_obj([
                ("kind", json_str("blob_ref")),
                ("digest", json_str(&self.digest)),
            ]),
        );
        if let Some(ref f) = self.filename {
            map.insert("filename".into(), json_str(f));
        }
        JsonValue::Object(map)
    }

    pub fn to_interrupt_meta_json(&self) -> JsonValue {
        let mut map = BTreeMap::new();
        map.insert("digest".into(), json_str(&self.digest));
        map.insert("mime_type".into(), json_str(&self.mime_type));
        if let Some(ref f) = self.filename {
            map.insert("filename".into(), json_str(f));
        }
        map.insert("size_bytes".into(), json_i64(self.size_bytes as i64));
        JsonValue::Object(map)
    }
}
