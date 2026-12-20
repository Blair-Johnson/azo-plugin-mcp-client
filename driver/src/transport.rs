use std::collections::{BTreeSet, HashMap, VecDeque};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex as AsyncMutex, oneshot};

use crate::config::{McpServerConfig, TransportKind};
use crate::protocol::{
    LEGACY_PROTOCOL_VERSIONS, MODERN_PROTOCOL_VERSIONS, McpError, ProtocolEra, SseParser,
    UNSUPPORTED_PROTOCOL_VERSION, build_rpc_request, client_info_json, is_modern_error_code,
    parse_rpc_response_body, select_modern_version, validate_capabilities_and_instructions,
    validate_server_info,
};

#[derive(Clone, Debug, Default)]
pub struct ClientMeta {
    pub initialized: bool,
    pub modern_confirmed: bool,
    pub protocol_version: Option<String>,
    pub protocol_era: Option<ProtocolEra>,
    pub server_info: Map<String, Value>,
    pub server_capabilities: Map<String, Value>,
    pub server_instructions: Option<String>,
    pub supported_versions: Vec<String>,
    pub last_error: Option<String>,
    pub session_id: Option<String>,
}

// ---------------------------------------------------------------------------
// Stdio MCP Client
// ---------------------------------------------------------------------------

struct StdioInner {
    child: Option<Child>,
    pgid: Option<u32>,
    stdin: Option<ChildStdin>,
    stdout_closed: Arc<AtomicBool>,
    stdout_task: Option<tokio::task::JoinHandle<()>>,
    stderr_task: Option<tokio::task::JoinHandle<()>>,
}

pub struct StdioMcpClient {
    pub config: McpServerConfig,
    lifecycle_lock: AsyncMutex<()>,
    write_lock: AsyncMutex<()>,
    io: Arc<StdMutex<StdioInner>>,
    stdin_handle: Arc<AsyncMutex<Option<ChildStdin>>>,
    pending: Arc<StdMutex<HashMap<u64, oneshot::Sender<Value>>>>,
    stderr_tail: Arc<StdMutex<VecDeque<String>>>,
    next_id: AtomicU64,
    pub tools_dirty: Arc<AtomicBool>,
    era_atomic: Arc<StdMutex<Option<ProtocolEra>>>,
    meta: Arc<StdMutex<ClientMeta>>,
}

impl StdioMcpClient {
    pub fn new(config: McpServerConfig) -> Self {
        Self {
            config,
            lifecycle_lock: AsyncMutex::new(()),
            write_lock: AsyncMutex::new(()),
            io: Arc::new(StdMutex::new(StdioInner {
                child: None,
                pgid: None,
                stdin: None,
                stdout_closed: Arc::new(AtomicBool::new(true)),
                stdout_task: None,
                stderr_task: None,
            })),
            stdin_handle: Arc::new(AsyncMutex::new(None)),
            pending: Arc::new(StdMutex::new(HashMap::new())),
            stderr_tail: Arc::new(StdMutex::new(VecDeque::with_capacity(40))),
            next_id: AtomicU64::new(1),
            tools_dirty: Arc::new(AtomicBool::new(true)),
            era_atomic: Arc::new(StdMutex::new(None)),
            meta: Arc::new(StdMutex::new(ClientMeta::default())),
        }
    }

    pub fn is_running(&self) -> bool {
        let mut io = self.io.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref mut child) = io.child {
            matches!(child.try_wait(), Ok(None)) && !io.stdout_closed.load(Ordering::Acquire)
        } else {
            false
        }
    }

    pub fn meta_snapshot(&self) -> ClientMeta {
        self.meta.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn set_last_error(&self, err: Option<String>) {
        self.meta.lock().unwrap_or_else(|e| e.into_inner()).last_error = err;
    }

    pub async fn start(&self) -> Result<(), McpError> {
        let _guard = self.lifecycle_lock.lock().await;
        if self.is_running() && self.meta_snapshot().initialized {
            return Ok(());
        }
        self.close_unlocked().await;

        let cmd_str = self.config.command.as_deref().ok_or_else(|| {
            McpError::Other(format!(
                "MCP stdio server {} missing command",
                self.config.name
            ))
        })?;

        let mut cmd = Command::new(cmd_str);
        cmd.args(&self.config.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(ref cwd) = self.config.cwd {
            cmd.current_dir(cwd);
        }
        for (k, v) in &self.config.env {
            cmd.env(k, v);
        }
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = cmd.spawn().map_err(|e| {
            let msg = format!("failed to start MCP server {}: {e}", self.config.name);
            self.set_last_error(Some(msg.clone()));
            McpError::Other(msg)
        })?;
        let pgid = child.id();
        let stdin = child.stdin.take().ok_or_else(|| {
            McpError::Other(format!("MCP server {} missing stdin", self.config.name))
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            McpError::Other(format!("MCP server {} missing stdout", self.config.name))
        })?;
        let stderr = child.stderr.take().ok_or_else(|| {
            McpError::Other(format!("MCP server {} missing stderr", self.config.name))
        })?;

        let stdout_closed = Arc::new(AtomicBool::new(false));
        {
            let mut tail = self.stderr_tail.lock().unwrap_or_else(|e| e.into_inner());
            tail.clear();
        }
        {
            let mut sh = self.stdin_handle.lock().await;
            *sh = Some(stdin);
        }

        // Stdout reader task
        let pending_c = Arc::clone(&self.pending);
        let stdin_c = Arc::clone(&self.stdin_handle);
        let tools_dirty_c = Arc::clone(&self.tools_dirty);
        let era_c = Arc::clone(&self.era_atomic);
        let closed_c = Arc::clone(&stdout_closed);
        let stdout_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                            continue;
                        };
                        let Some(obj) = msg.as_object() else {
                            continue;
                        };
                        if obj.contains_key("id")
                            && (obj.contains_key("result") || obj.contains_key("error"))
                        {
                            if let Some(req_id) = obj.get("id").and_then(Value::as_u64) {
                                let tx = pending_c
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&req_id);
                                if let Some(tx) = tx {
                                    let _ = tx.send(msg);
                                }
                            }
                            continue;
                        }
                        let method = obj.get("method").and_then(Value::as_str);
                        let era = *era_c.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(m) = method {
                            if let Some(req_id_val) = obj.get("id") {
                                // Only answer server requests on legacy stdio connections!
                                if era == Some(ProtocolEra::Legacy) {
                                    let reply = if m == "ping" {
                                        json!({"jsonrpc": "2.0", "id": req_id_val, "result": {}})
                                    } else {
                                        json!({
                                            "jsonrpc": "2.0",
                                            "id": req_id_val,
                                            "error": {"code": -32601, "message": "Unsupported client method"}
                                        })
                                    };
                                    let mut guard = stdin_c.lock().await;
                                    if let Some(ref mut w) = *guard {
                                        let mut s =
                                            serde_json::to_string(&reply).unwrap_or_default();
                                        s.push('\n');
                                        let _ = w.write_all(s.as_bytes()).await;
                                        let _ = w.flush().await;
                                    }
                                }
                            } else if m == "notifications/tools/list_changed"
                                && era == Some(ProtocolEra::Legacy)
                            {
                                tools_dirty_c.store(true, Ordering::Release);
                            }
                        }
                    }
                }
            }
            closed_c.store(true, Ordering::Release);
            // Drop all pending senders so waiting callers wake immediately on EOF!
            pending_c.lock().unwrap_or_else(|e| e.into_inner()).clear();
        });

        // Stderr tail task
        let stderr_tail_c = Arc::clone(&self.stderr_tail);
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = line.trim_end();
                        if !trimmed.is_empty() {
                            let mut q = stderr_tail_c.lock().unwrap_or_else(|e| e.into_inner());
                            if q.len() >= 40 {
                                q.pop_front();
                            }
                            q.push_back(trimmed.to_string());
                        }
                    }
                }
            }
        });

        {
            let mut io = self.io.lock().unwrap_or_else(|e| e.into_inner());
            io.child = Some(child);
            io.pgid = pgid;
            io.stdin = None;
            io.stdout_closed = stdout_closed;
            io.stdout_task = Some(stdout_task);
            io.stderr_task = Some(stderr_task);
        }

        if let Err(e) = self.initialize_protocol().await {
            self.set_last_error(Some(e.to_string()));
            self.close_unlocked().await;
            return Err(e);
        }
        Ok(())
    }

    pub async fn close(&self) {
        let _guard = self.lifecycle_lock.lock().await;
        self.close_unlocked().await;
    }

    async fn close_unlocked(&self) {
        {
            let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
            meta.initialized = false;
            meta.modern_confirmed = false;
            meta.protocol_version = None;
            meta.protocol_era = None;
            meta.server_info.clear();
            meta.server_capabilities.clear();
            meta.server_instructions = None;
            meta.supported_versions.clear();
        }
        *self.era_atomic.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.tools_dirty.store(true, Ordering::Release);
        self.pending.lock().unwrap_or_else(|e| e.into_inner()).clear();

        // Drop stdin (EOF signal)
        {
            let mut sh = self.stdin_handle.lock().await;
            *sh = None;
        }

        let (mut child_opt, pgid, stdout_task, stderr_task) = {
            let mut io = self.io.lock().unwrap_or_else(|e| e.into_inner());
            (
                io.child.take(),
                io.pgid.take(),
                io.stdout_task.take(),
                io.stderr_task.take(),
            )
        };

        if let Some(ref mut child) = child_opt {
            // Fast graceful wait -> SIGTERM pgid -> SIGKILL pgid (fits well inside 350ms total!)
            if tokio::time::timeout(Duration::from_millis(100), child.wait())
                .await
                .is_err()
            {
                signal_process_group(pgid, false);
                if tokio::time::timeout(Duration::from_millis(120), child.wait())
                    .await
                    .is_err()
                {
                    signal_process_group(pgid, true);
                    let _ = child.kill().await;
                    let _ = tokio::time::timeout(Duration::from_millis(80), child.wait()).await;
                }
            }
            // Ensure no lingering grandchild remains in the process group.
            signal_process_group(pgid, true);
        }

        if let Some(t) = stdout_task {
            t.abort();
        }
        if let Some(t) = stderr_task {
            t.abort();
        }
    }

    async fn send_raw(&self, msg: &Value) -> Result<(), McpError> {
        let _w = self.write_lock.lock().await;
        let mut sh = self.stdin_handle.lock().await;
        let Some(ref mut stdin) = *sh else {
            return Err(McpError::Other(format!(
                "MCP server {} is not running",
                self.config.name
            )));
        };
        let mut line = serde_json::to_string(msg)
            .map_err(|e| McpError::Other(format!("JSON encode failed: {e}")))?;
        line.push('\n');
        stdin.write_all(line.as_bytes()).await.map_err(|e| {
            McpError::Other(format!("write failed for MCP server {}: {e}", self.config.name))
        })?;
        stdin.flush().await.map_err(|e| {
            McpError::Other(format!("flush failed for MCP server {}: {e}", self.config.name))
        })?;
        Ok(())
    }

    async fn notify(&self, method: &str, params: Option<Value>) -> Result<(), McpError> {
        let mut msg = Map::new();
        msg.insert("jsonrpc".into(), Value::String("2.0".into()));
        msg.insert("method".into(), Value::String(method.into()));
        if let Some(p) = params {
            msg.insert("params".into(), p);
        }
        self.send_raw(&Value::Object(msg)).await
    }

    async fn request_once(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        timeout: Duration,
        cancel_rx: Option<&mut oneshot::Receiver<()>>,
    ) -> Result<Map<String, Value>, McpError> {
        if !self.is_running() {
            return Err(McpError::Other(format!(
                "MCP server {} is not running",
                self.config.name
            )));
        }
        let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (era, proto_ver) = {
            let m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
            (
                m.protocol_era.unwrap_or(ProtocolEra::Modern),
                m.protocol_version.clone(),
            )
        };
        let message = build_rpc_request(request_id, method, params, era, proto_ver.as_deref());

        let (tx, rx) = oneshot::channel::<Value>();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(request_id, tx);

        if let Err(e) = self.send_raw(&message).await {
            self.pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&request_id);
            return Err(e);
        }

        let wait_res = if let Some(crx) = cancel_rx {
            tokio::select! {
                r = tokio::time::timeout(timeout, rx) => {
                    match r {
                        Ok(Ok(val)) => Ok(val),
                        Ok(Err(_)) => Err(McpError::Other(format!(
                            "MCP server {} closed while waiting for {method}",
                            self.config.name
                        ))),
                        Err(_) => Err(McpError::Timeout(format!(
                            "timed out waiting for {method} from MCP server {}",
                            self.config.name
                        ))),
                    }
                }
                _ = crx => Err(McpError::Cancelled(format!(
                    "MCP request {method} on {} was cancelled",
                    self.config.name
                ))),
            }
        } else {
            match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(val)) => Ok(val),
                Ok(Err(_)) => Err(McpError::Other(format!(
                    "MCP server {} closed while waiting for {method}",
                    self.config.name
                ))),
                Err(_) => Err(McpError::Timeout(format!(
                    "timed out waiting for {method} from MCP server {}",
                    self.config.name
                ))),
            }
        };

        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&request_id);

        let response = match wait_res {
            Ok(v) => v,
            Err(e @ (McpError::Timeout(_) | McpError::Cancelled(_))) => {
                if method != "initialize" {
                    let reason = match &e {
                        McpError::Timeout(_) => "Request timed out",
                        _ => "Request cancelled",
                    };
                    let _ = self
                        .notify(
                            "notifications/cancelled",
                            Some(json!({"requestId": request_id, "reason": reason})),
                        )
                        .await;
                }
                return Err(e);
            }
            Err(e) => return Err(e),
        };

        let (result, updated_info) =
            parse_rpc_response_body(method, &self.config.name, era, request_id, &response)?;
        if let Some(info) = updated_info {
            self.meta.lock().unwrap_or_else(|e| e.into_inner()).server_info = info;
        }
        Ok(result)
    }

    async fn request(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        timeout: Option<Duration>,
        mut cancel_rx: Option<&mut oneshot::Receiver<()>>,
    ) -> Result<Map<String, Value>, McpError> {
        let mut attempted: BTreeSet<Option<String>> = BTreeSet::new();
        let total = timeout.unwrap_or_else(|| Duration::from_secs_f64(self.config.timeout_seconds));
        let deadline = Instant::now() + total;

        loop {
            let cur_ver = self.meta_snapshot().protocol_version;
            attempted.insert(cur_ver);
            let rem = deadline.saturating_duration_since(Instant::now());
            match self
                .request_once(method, params.clone(), rem, cancel_rx.as_deref_mut())
                .await
            {
                Ok(res) => return Ok(res),
                Err(McpError::Rpc {
                    method: m,
                    server,
                    code,
                    message,
                    data,
                }) => {
                    let is_modern = self.meta_snapshot().protocol_era == Some(ProtocolEra::Modern);
                    if !is_modern || !is_modern_error_code(code) {
                        return Err(McpError::Rpc {
                            method: m,
                            server,
                            code,
                            message,
                            data,
                        });
                    }
                    self.meta
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .modern_confirmed = true;
                    if code != UNSUPPORTED_PROTOCOL_VERSION {
                        return Err(McpError::Rpc {
                            method: m,
                            server,
                            code,
                            message,
                            data,
                        });
                    }
                    let Some(dobj) = data.as_ref().and_then(Value::as_object) else {
                        return Err(McpError::Other(String::from(
                            "Malformed UnsupportedProtocolVersion error data",
                        )));
                    };
                    if !dobj.get("requested").is_some_and(Value::is_string) {
                        return Err(McpError::Other(String::from(
                            "Malformed UnsupportedProtocolVersion error data",
                        )));
                    }
                    let (ver, supported) =
                        select_modern_version(&self.config.name, dobj.get("supported"))?;
                    if attempted.contains(&Some(ver.clone())) {
                        return Err(McpError::Other(format!(
                            "MCP server {} rejected mutually supported version {ver}",
                            self.config.name
                        )));
                    }
                    {
                        let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                        meta.protocol_version = Some(ver);
                        meta.supported_versions = supported;
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn initialize_protocol(&self) -> Result<(), McpError> {
        {
            let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
            meta.protocol_era = Some(ProtocolEra::Modern);
            meta.protocol_version = Some(MODERN_PROTOCOL_VERSIONS[0].to_string());
        }
        *self.era_atomic.lock().unwrap_or_else(|e| e.into_inner()) = Some(ProtocolEra::Modern);

        match self.request("server/discover", None, None, None).await {
            Ok(result) => {
                let (ver, supported) =
                    select_modern_version(&self.config.name, result.get("supportedVersions"))?;
                let (caps, instructions) = validate_capabilities_and_instructions(&result)?;
                let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                meta.modern_confirmed = true;
                meta.protocol_version = Some(ver);
                meta.supported_versions = supported;
                meta.server_capabilities = caps;
                meta.server_instructions = instructions;
                meta.initialized = true;
                meta.last_error = None;
            }
            Err(err @ (McpError::Rpc { .. } | McpError::Timeout(_))) => {
                if self.meta_snapshot().modern_confirmed {
                    return Err(err);
                }
                {
                    let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                    meta.protocol_era = Some(ProtocolEra::Legacy);
                    meta.protocol_version = None;
                }
                *self.era_atomic.lock().unwrap_or_else(|e| e.into_inner()) =
                    Some(ProtocolEra::Legacy);

                let mut init_params = Map::new();
                init_params.insert(
                    "protocolVersion".into(),
                    Value::String(LEGACY_PROTOCOL_VERSIONS[0].into()),
                );
                init_params.insert("capabilities".into(), json!({}));
                init_params.insert("clientInfo".into(), client_info_json());

                let result = self
                    .request("initialize", Some(init_params), None, None)
                    .await?;
                let ver = result
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !LEGACY_PROTOCOL_VERSIONS.contains(&ver) {
                    return Err(McpError::Other(format!(
                        "MCP server {} selected unsupported legacy version '{ver}'",
                        self.config.name
                    )));
                }
                let sinfo = validate_server_info(result.get("serverInfo"))?;
                let (caps, instructions) = validate_capabilities_and_instructions(&result)?;
                {
                    let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                    meta.protocol_version = Some(ver.to_string());
                    meta.server_info = sinfo;
                    meta.server_capabilities = caps;
                    meta.server_instructions = instructions;
                    meta.initialized = true;
                    meta.last_error = None;
                }
                self.notify("notifications/initialized", None).await?;
            }
            Err(e) => return Err(e),
        }

        self.tools_dirty.store(true, Ordering::Release);
        Ok(())
    }

    pub async fn list_tools(&self) -> Result<Vec<Value>, McpError> {
        self.start().await?;
        let snap = self.meta_snapshot();
        if snap.protocol_era == Some(ProtocolEra::Legacy)
            && !snap.server_capabilities.contains_key("tools")
        {
            self.tools_dirty.store(false, Ordering::Release);
            return Ok(Vec::new());
        }
        let mut tools = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen_cursors: BTreeSet<String> = BTreeSet::new();
        loop {
            let params = cursor.as_ref().map(|c| {
                let mut m = Map::new();
                m.insert("cursor".into(), Value::String(c.clone()));
                m
            });
            let result = self.request("tools/list", params, None, None).await?;
            let batch = result
                .get("tools")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    McpError::Other(format!(
                        "tools/list on {} returned non-list tools",
                        self.config.name
                    ))
                })?;
            for item in batch {
                if item.is_object() {
                    tools.push(item.clone());
                }
            }
            match result.get("nextCursor") {
                None | Some(Value::Null) => break,
                Some(Value::String(nc)) if nc.is_empty() => break,
                Some(Value::String(nc)) => {
                    if !seen_cursors.insert(nc.clone()) {
                        return Err(McpError::Other(format!(
                            "tools/list on {} returned an invalid or repeated cursor",
                            self.config.name
                        )));
                    }
                    cursor = Some(nc.clone());
                }
                Some(_) => {
                    return Err(McpError::Other(format!(
                        "tools/list on {} returned an invalid or repeated cursor",
                        self.config.name
                    )));
                }
            }
        }
        self.tools_dirty.store(false, Ordering::Release);
        self.set_last_error(None);
        Ok(tools)
    }

    pub async fn call_tool(
        &self,
        tool_name: &str,
        arguments: Value,
        cancel_rx: Option<&mut oneshot::Receiver<()>>,
    ) -> Result<Value, McpError> {
        self.start().await?;
        let snap = self.meta_snapshot();
        if snap.protocol_era == Some(ProtocolEra::Legacy)
            && !snap.server_capabilities.contains_key("tools")
        {
            return Err(McpError::Other(format!(
                "MCP server {} does not advertise tools",
                self.config.name
            )));
        }
        let mut params = Map::new();
        params.insert("name".into(), Value::String(tool_name.to_string()));
        params.insert(
            "arguments".into(),
            if arguments.is_object() {
                arguments
            } else {
                json!({})
            },
        );
        let result = self
            .request(
                "tools/call",
                Some(params),
                Some(Duration::from_secs_f64(self.config.timeout_seconds)),
                cancel_rx,
            )
            .await?;
        self.set_last_error(None);
        Ok(Value::Object(result))
    }
}

fn signal_process_group(pgid: Option<u32>, force_kill: bool) {
    #[cfg(unix)]
    if let Some(pid) = pgid
        && let Some(p) = rustix::process::Pid::from_raw(pid as i32)
    {
        let sig = if force_kill {
            rustix::process::Signal::KILL
        } else {
            rustix::process::Signal::TERM
        };
        let _ = rustix::process::kill_process_group(p, sig);
    }
    #[cfg(not(unix))]
    {
        let _ = (pgid, force_kill);
    }
}

// ---------------------------------------------------------------------------
// Streamable HTTP MCP Client
// ---------------------------------------------------------------------------

pub struct StreamableHttpMcpClient {
    pub config: McpServerConfig,
    lifecycle_lock: AsyncMutex<()>,
    http_client: AsyncMutex<Option<reqwest::Client>>,
    next_id: AtomicU64,
    pub tools_dirty: Arc<AtomicBool>,
    meta: Arc<StdMutex<ClientMeta>>,
}

impl StreamableHttpMcpClient {
    pub fn new(config: McpServerConfig) -> Self {
        Self {
            config,
            lifecycle_lock: AsyncMutex::new(()),
            http_client: AsyncMutex::new(None),
            next_id: AtomicU64::new(1),
            tools_dirty: Arc::new(AtomicBool::new(true)),
            meta: Arc::new(StdMutex::new(ClientMeta::default())),
        }
    }

    pub fn is_running(&self) -> bool {
        self.meta_snapshot().initialized
    }

    pub fn meta_snapshot(&self) -> ClientMeta {
        self.meta.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn set_last_error(&self, err: Option<String>) {
        self.meta.lock().unwrap_or_else(|e| e.into_inner()).last_error = err;
    }

    async fn get_or_build_client(&self) -> Result<reqwest::Client, McpError> {
        let mut guard = self.http_client.lock().await;
        if let Some(ref c) = *guard {
            return Ok(c.clone());
        }
        let mut builder = reqwest::Client::builder();
        if !self.config.verify_ssl {
            builder = builder.danger_accept_invalid_certs(true);
        }
        if let Some(ref ca_path) = self.config.ca_file {
            let pem = std::fs::read(ca_path).map_err(|e| {
                McpError::Other(format!(
                    "invalid TLS ca_file for MCP HTTP server {}: {e}",
                    self.config.name
                ))
            })?;
            let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| {
                McpError::Other(format!(
                    "invalid PEM certificate bundle for MCP HTTP server {}: {e}",
                    self.config.name
                ))
            })?;
            if certs.is_empty() {
                return Err(McpError::Other(format!(
                    "no PEM certificates found in ca_file for MCP HTTP server {}",
                    self.config.name
                )));
            }
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }
        let client = builder.build().map_err(|e| {
            McpError::Other(format!(
                "failed to build HTTP client for {}: {e}",
                self.config.name
            ))
        })?;
        *guard = Some(client.clone());
        Ok(client)
    }

    pub async fn start(&self) -> Result<(), McpError> {
        let _guard = self.lifecycle_lock.lock().await;
        if self.meta_snapshot().initialized {
            return Ok(());
        }
        self.close_unlocked().await;
        if let Err(e) = self.initialize_protocol().await {
            self.set_last_error(Some(e.to_string()));
            self.close_unlocked().await;
            return Err(e);
        }
        Ok(())
    }

    pub async fn close(&self) {
        let _guard = self.lifecycle_lock.lock().await;
        self.close_unlocked().await;
    }

    async fn close_unlocked(&self) {
        let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        meta.initialized = false;
        meta.modern_confirmed = false;
        meta.protocol_version = None;
        meta.protocol_era = None;
        meta.server_info.clear();
        meta.server_capabilities.clear();
        meta.server_instructions = None;
        meta.supported_versions.clear();
        meta.session_id = None;
        self.tools_dirty.store(true, Ordering::Release);
    }

    fn build_headers(&self, method: Option<&str>) -> Result<HeaderMap, McpError> {
        let mut map = HeaderMap::new();
        for (k, v) in &self.config.headers {
            let hn = HeaderName::from_bytes(k.as_bytes()).map_err(|e| {
                McpError::Other(format!("invalid HTTP header name '{k}': {e}"))
            })?;
            let hv = HeaderValue::from_str(v).map_err(|e| {
                McpError::Other(format!("invalid HTTP header value for '{k}': {e}"))
            })?;
            map.insert(hn, hv);
        }
        map.insert(
            reqwest::header::ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        map.insert(
            reqwest::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        if let Some(m) = method
            && let Ok(hv) = HeaderValue::from_str(m)
        {
            map.insert(HeaderName::from_static("mcp-method"), hv);
        }
        let snap = self.meta_snapshot();
        if let Some(ref pv) = snap.protocol_version
            && let Ok(hv) = HeaderValue::from_str(pv)
        {
            map.insert(HeaderName::from_static("mcp-protocol-version"), hv);
        }
        if let Some(ref sid) = snap.session_id
            && let Ok(hv) = HeaderValue::from_str(sid)
        {
            map.insert(HeaderName::from_static("mcp-session-id"), hv);
        }
        Ok(map)
    }

    async fn post_rpc(
        &self,
        message: &Value,
        expected_id: Option<u64>,
        timeout: Duration,
        mut cancel_rx: Option<&mut oneshot::Receiver<()>>,
    ) -> Result<Option<Value>, McpError> {
        let url = self.config.url.as_deref().ok_or_else(|| {
            McpError::Other(format!("MCP HTTP server {} has no URL", self.config.name))
        })?;
        if timeout.is_zero() {
            return Err(McpError::Timeout(format!(
                "timed out before requesting MCP HTTP server {}",
                self.config.name
            )));
        }
        let client = self.get_or_build_client().await?;
        let method_hdr = message.get("method").and_then(Value::as_str);
        let headers = self.build_headers(method_hdr)?;
        let body_bytes = serde_json::to_vec(message)
            .map_err(|e| McpError::Other(format!("JSON encode failed: {e}")))?;

        let deadline = Instant::now() + timeout;
        let send_fut = client
            .post(url)
            .headers(headers)
            .body(body_bytes)
            .timeout(timeout)
            .send();

        let resp = if let Some(crx) = cancel_rx.as_deref_mut() {
            tokio::select! {
                r = send_fut => r,
                _ = crx => {
                    return Err(McpError::Cancelled(format!(
                        "MCP HTTP request on {} was cancelled",
                        self.config.name
                    )));
                }
            }
        } else {
            send_fut.await
        }
        .map_err(|e| {
            if e.is_timeout() {
                McpError::Timeout(format!(
                    "timed out contacting MCP HTTP server {}",
                    self.config.name
                ))
            } else {
                McpError::Other(format!(
                    "MCP HTTP request failed for {}: {e}",
                    self.config.name
                ))
            }
        })?;

        let status = resp.status().as_u16();
        if let Some(sid) = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
        {
            self.meta
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .session_id = Some(sid.to_string());
        }

        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();

        if status == 202 {
            if let Some(eid) = expected_id {
                return Err(McpError::Other(format!(
                    "MCP HTTP server accepted request {eid} without a response"
                )));
            }
            return Ok(None);
        }

        if content_type == "text/event-stream" {
            let mut parser = SseParser::default();
            let mut stream = resp.bytes_stream();
            loop {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Err(McpError::Timeout(format!(
                        "timed out reading MCP HTTP SSE response from {}",
                        self.config.name
                    )));
                }
                let next_res = if let Some(crx) = cancel_rx.as_deref_mut() {
                    tokio::select! {
                        r = tokio::time::timeout(rem, stream.next()) => r,
                        _ = crx => {
                            return Err(McpError::Cancelled(format!(
                                "MCP HTTP SSE request on {} was cancelled",
                                self.config.name
                            )));
                        }
                    }
                } else {
                    tokio::time::timeout(rem, stream.next()).await
                };
                let Some(chunk_res) = (match next_res {
                    Ok(item) => item,
                    Err(_) => {
                        return Err(McpError::Timeout(format!(
                            "timed out reading MCP HTTP SSE response from {}",
                            self.config.name
                        )));
                    }
                }) else {
                    break;
                };
                let bytes = chunk_res.map_err(|e| {
                    McpError::Other(format!(
                        "MCP HTTP SSE read error from {}: {e}",
                        self.config.name
                    ))
                })?;
                for ev in parser.push_bytes(&bytes)? {
                    if let Some(matched) = self.accept_sse_message(ev, expected_id) {
                        return Ok(Some(matched));
                    }
                }
            }
            for ev in parser.finish()? {
                if let Some(matched) = self.accept_sse_message(ev, expected_id) {
                    return Ok(Some(matched));
                }
            }
            if let Some(eid) = expected_id {
                return Err(McpError::Other(format!(
                    "MCP HTTP response ended without response id {eid}"
                )));
            }
            return Ok(None);
        }

        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(McpError::Timeout(format!(
                "timed out reading MCP HTTP response from {}",
                self.config.name
            )));
        }
        let body_res = if let Some(crx) = cancel_rx.as_deref_mut() {
            tokio::select! {
                r = tokio::time::timeout(rem, resp.bytes()) => r,
                _ = crx => {
                    return Err(McpError::Cancelled(format!(
                        "MCP HTTP request on {} was cancelled",
                        self.config.name
                    )));
                }
            }
        } else {
            tokio::time::timeout(rem, resp.bytes()).await
        };
        let body = body_res
            .map_err(|_| {
                McpError::Timeout(format!(
                    "timed out reading MCP HTTP response from {}",
                    self.config.name
                ))
            })?
            .map_err(|e| {
                McpError::Other(format!(
                    "MCP HTTP read error from {}: {e}",
                    self.config.name
                ))
            })?;

        if body.is_empty() {
            if status >= 400 {
                return Err(McpError::Other(format!(
                    "MCP HTTP server returned HTTP {status} without a response body"
                )));
            }
            return Ok(None);
        }
        let parsed: Value = serde_json::from_slice(&body).map_err(|_| {
            McpError::Other(format!(
                "MCP HTTP server returned invalid JSON (HTTP {status})"
            ))
        })?;
        if !parsed.is_object() {
            return Err(McpError::Other(String::from(
                "MCP HTTP server returned a non-object JSON response",
            )));
        }
        Ok(Some(parsed))
    }

    fn accept_sse_message(&self, msg: Value, expected_id: Option<u64>) -> Option<Value> {
        if let Some(obj) = msg.as_object() {
            if obj.get("method").and_then(Value::as_str) == Some("notifications/tools/list_changed")
                && !obj.contains_key("id")
            {
                self.tools_dirty.store(true, Ordering::Release);
            }
            if let Some(eid) = expected_id
                && obj.get("id").and_then(Value::as_u64) == Some(eid)
            {
                return Some(msg);
            }
        }
        None
    }

    async fn notify(&self, method: &str, params: Option<Value>) -> Result<(), McpError> {
        let mut msg = Map::new();
        msg.insert("jsonrpc".into(), Value::String("2.0".into()));
        msg.insert("method".into(), Value::String(method.into()));
        if let Some(p) = params {
            msg.insert("params".into(), p);
        }
        let _ = self
            .post_rpc(
                &Value::Object(msg),
                None,
                Duration::from_secs_f64(self.config.timeout_seconds),
                None,
            )
            .await?;
        Ok(())
    }

    async fn request_once(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        timeout: Duration,
        cancel_rx: Option<&mut oneshot::Receiver<()>>,
    ) -> Result<Map<String, Value>, McpError> {
        let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (era, proto_ver) = {
            let m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
            (
                m.protocol_era.unwrap_or(ProtocolEra::Modern),
                m.protocol_version.clone(),
            )
        };
        let message = build_rpc_request(request_id, method, params, era, proto_ver.as_deref());

        let resp_opt = match self
            .post_rpc(&message, Some(request_id), timeout, cancel_rx)
            .await
        {
            Ok(v) => v,
            Err(e @ (McpError::Timeout(_) | McpError::Cancelled(_))) => {
                if method != "initialize" {
                    let reason = match &e {
                        McpError::Timeout(_) => "Request timed out",
                        _ => "Request cancelled",
                    };
                    let _ = self
                        .notify(
                            "notifications/cancelled",
                            Some(json!({"requestId": request_id, "reason": reason})),
                        )
                        .await;
                }
                return Err(e);
            }
            Err(e) => return Err(e),
        };

        let Some(response) = resp_opt else {
            return Err(McpError::Other(format!(
                "MCP HTTP server returned no response to {method}"
            )));
        };

        let (result, updated_info) =
            parse_rpc_response_body(method, &self.config.name, era, request_id, &response)?;
        if let Some(info) = updated_info {
            self.meta.lock().unwrap_or_else(|e| e.into_inner()).server_info = info;
        }
        Ok(result)
    }

    async fn request(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        timeout: Option<Duration>,
        mut cancel_rx: Option<&mut oneshot::Receiver<()>>,
    ) -> Result<Map<String, Value>, McpError> {
        let mut attempted: BTreeSet<Option<String>> = BTreeSet::new();
        let total = timeout.unwrap_or_else(|| Duration::from_secs_f64(self.config.timeout_seconds));
        let deadline = Instant::now() + total;

        loop {
            let cur_ver = self.meta_snapshot().protocol_version;
            attempted.insert(cur_ver);
            let rem = deadline.saturating_duration_since(Instant::now());
            match self
                .request_once(method, params.clone(), rem, cancel_rx.as_deref_mut())
                .await
            {
                Ok(res) => return Ok(res),
                Err(McpError::Rpc {
                    method: m,
                    server,
                    code,
                    message,
                    data,
                }) => {
                    let is_modern = self.meta_snapshot().protocol_era == Some(ProtocolEra::Modern);
                    if !is_modern || !is_modern_error_code(code) {
                        return Err(McpError::Rpc {
                            method: m,
                            server,
                            code,
                            message,
                            data,
                        });
                    }
                    self.meta
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .modern_confirmed = true;
                    if code != UNSUPPORTED_PROTOCOL_VERSION {
                        return Err(McpError::Rpc {
                            method: m,
                            server,
                            code,
                            message,
                            data,
                        });
                    }
                    let Some(dobj) = data.as_ref().and_then(Value::as_object) else {
                        return Err(McpError::Other(String::from(
                            "Malformed UnsupportedProtocolVersion error data",
                        )));
                    };
                    if !dobj.get("requested").is_some_and(Value::is_string) {
                        return Err(McpError::Other(String::from(
                            "Malformed UnsupportedProtocolVersion error data",
                        )));
                    }
                    let (ver, supported) =
                        select_modern_version(&self.config.name, dobj.get("supported"))?;
                    if attempted.contains(&Some(ver.clone())) {
                        return Err(McpError::Other(format!(
                            "MCP server {} rejected mutually supported version {ver}",
                            self.config.name
                        )));
                    }
                    {
                        let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                        meta.protocol_version = Some(ver);
                        meta.supported_versions = supported;
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn initialize_protocol(&self) -> Result<(), McpError> {
        {
            let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
            meta.protocol_era = Some(ProtocolEra::Modern);
            meta.protocol_version = Some(MODERN_PROTOCOL_VERSIONS[0].to_string());
        }

        match self.request("server/discover", None, None, None).await {
            Ok(result) => {
                let (ver, supported) =
                    select_modern_version(&self.config.name, result.get("supportedVersions"))?;
                let (caps, instructions) = validate_capabilities_and_instructions(&result)?;
                let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                meta.modern_confirmed = true;
                meta.protocol_version = Some(ver);
                meta.supported_versions = supported;
                meta.server_capabilities = caps;
                meta.server_instructions = instructions;
                meta.initialized = true;
                meta.last_error = None;
            }
            Err(err @ (McpError::Rpc { .. } | McpError::Timeout(_))) => {
                if self.meta_snapshot().modern_confirmed {
                    return Err(err);
                }
                {
                    let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                    meta.protocol_era = Some(ProtocolEra::Legacy);
                    meta.protocol_version = None;
                }
                let mut init_params = Map::new();
                init_params.insert(
                    "protocolVersion".into(),
                    Value::String(LEGACY_PROTOCOL_VERSIONS[0].into()),
                );
                init_params.insert("capabilities".into(), json!({}));
                init_params.insert("clientInfo".into(), client_info_json());

                let result = self
                    .request("initialize", Some(init_params), None, None)
                    .await?;
                let ver = result
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !LEGACY_PROTOCOL_VERSIONS.contains(&ver) {
                    return Err(McpError::Other(format!(
                        "MCP server {} selected unsupported legacy version '{ver}'",
                        self.config.name
                    )));
                }
                let sinfo = validate_server_info(result.get("serverInfo"))?;
                let (caps, instructions) = validate_capabilities_and_instructions(&result)?;
                {
                    let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                    meta.protocol_version = Some(ver.to_string());
                    meta.server_info = sinfo;
                    meta.server_capabilities = caps;
                    meta.server_instructions = instructions;
                    meta.initialized = true;
                    meta.last_error = None;
                }
                self.notify("notifications/initialized", None).await?;
            }
            Err(e) => return Err(e),
        }

        self.tools_dirty.store(true, Ordering::Release);
        Ok(())
    }

    pub async fn list_tools(&self) -> Result<Vec<Value>, McpError> {
        self.start().await?;
        let snap = self.meta_snapshot();
        if snap.protocol_era == Some(ProtocolEra::Legacy)
            && !snap.server_capabilities.contains_key("tools")
        {
            self.tools_dirty.store(false, Ordering::Release);
            return Ok(Vec::new());
        }
        let mut tools = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen_cursors: BTreeSet<String> = BTreeSet::new();
        loop {
            let params = cursor.as_ref().map(|c| {
                let mut m = Map::new();
                m.insert("cursor".into(), Value::String(c.clone()));
                m
            });
            let result = self.request("tools/list", params, None, None).await?;
            let batch = result
                .get("tools")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    McpError::Other(format!(
                        "tools/list on {} returned non-list tools",
                        self.config.name
                    ))
                })?;
            for item in batch {
                if item.is_object() {
                    tools.push(item.clone());
                }
            }
            match result.get("nextCursor") {
                None | Some(Value::Null) => break,
                Some(Value::String(nc)) if nc.is_empty() => break,
                Some(Value::String(nc)) => {
                    if !seen_cursors.insert(nc.clone()) {
                        return Err(McpError::Other(format!(
                            "tools/list on {} returned an invalid or repeated cursor",
                            self.config.name
                        )));
                    }
                    cursor = Some(nc.clone());
                }
                Some(_) => {
                    return Err(McpError::Other(format!(
                        "tools/list on {} returned an invalid or repeated cursor",
                        self.config.name
                    )));
                }
            }
        }
        self.tools_dirty.store(false, Ordering::Release);
        self.set_last_error(None);
        Ok(tools)
    }

    pub async fn call_tool(
        &self,
        tool_name: &str,
        arguments: Value,
        cancel_rx: Option<&mut oneshot::Receiver<()>>,
    ) -> Result<Value, McpError> {
        self.start().await?;
        let snap = self.meta_snapshot();
        if snap.protocol_era == Some(ProtocolEra::Legacy)
            && !snap.server_capabilities.contains_key("tools")
        {
            return Err(McpError::Other(format!(
                "MCP server {} does not advertise tools",
                self.config.name
            )));
        }
        let mut params = Map::new();
        params.insert("name".into(), Value::String(tool_name.to_string()));
        params.insert(
            "arguments".into(),
            if arguments.is_object() {
                arguments
            } else {
                json!({})
            },
        );
        let result = self
            .request(
                "tools/call",
                Some(params),
                Some(Duration::from_secs_f64(self.config.timeout_seconds)),
                cancel_rx,
            )
            .await?;
        self.set_last_error(None);
        Ok(Value::Object(result))
    }
}

// ---------------------------------------------------------------------------
// Unified McpClient
// ---------------------------------------------------------------------------

pub enum McpClient {
    Stdio(StdioMcpClient),
    Http(StreamableHttpMcpClient),
}

impl McpClient {
    pub fn from_config(cfg: McpServerConfig) -> Self {
        match cfg.transport {
            TransportKind::Stdio => Self::Stdio(StdioMcpClient::new(cfg)),
            TransportKind::Http => Self::Http(StreamableHttpMcpClient::new(cfg)),
        }
    }

    pub fn is_running(&self) -> bool {
        match self {
            Self::Stdio(c) => c.is_running(),
            Self::Http(c) => c.is_running(),
        }
    }

    pub fn is_tools_dirty(&self) -> bool {
        match self {
            Self::Stdio(c) => c.tools_dirty.load(Ordering::Acquire),
            Self::Http(c) => c.tools_dirty.load(Ordering::Acquire),
        }
    }

    pub fn meta_snapshot(&self) -> ClientMeta {
        match self {
            Self::Stdio(c) => c.meta_snapshot(),
            Self::Http(c) => c.meta_snapshot(),
        }
    }

    pub fn set_last_error(&self, err: Option<String>) {
        match self {
            Self::Stdio(c) => c.set_last_error(err),
            Self::Http(c) => c.set_last_error(err),
        }
    }

    pub async fn list_tools(&self) -> Result<Vec<Value>, McpError> {
        match self {
            Self::Stdio(c) => c.list_tools().await,
            Self::Http(c) => c.list_tools().await,
        }
    }

    pub async fn call_tool(
        &self,
        tool_name: &str,
        arguments: Value,
        cancel_rx: Option<&mut oneshot::Receiver<()>>,
    ) -> Result<Value, McpError> {
        match self {
            Self::Stdio(c) => c.call_tool(tool_name, arguments, cancel_rx).await,
            Self::Http(c) => c.call_tool(tool_name, arguments, cancel_rx).await,
        }
    }

    pub async fn close(&self) {
        match self {
            Self::Stdio(c) => c.close().await,
            Self::Http(c) => c.close().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn stdio_modern_2026_07_28_negotiation_and_call() {
        let script = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method")
    mid = msg.get("id")
    if m == "server/discover":
        out = {
            "jsonrpc": "2.0",
            "id": mid,
            "result": {
                "supportedVersions": ["2026-07-28"],
                "capabilities": {"tools": {}},
                "_meta": {"io.modelcontextprotocol/serverInfo": {"name": "mock-modern", "version": "1.0"}}
            }
        }
    elif m == "tools/list":
        out = {
            "jsonrpc": "2.0",
            "id": mid,
            "result": {
                "tools": [{"name": "echo", "description": "Echo text", "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}}]
            }
        }
    elif m == "tools/call":
        args = msg["params"]["arguments"]
        out = {
            "jsonrpc": "2.0",
            "id": mid,
            "result": {"content": [{"type": "text", "text": "echo:" + args["text"]}]}
        }
    else:
        continue
    sys.stdout.write(json.dumps(out) + "\n")
    sys.stdout.flush()
"#;
        let cfg = McpServerConfig {
            raw_name: "modern".into(),
            name: "modern".into(),
            key_hash: "0000000000000001".into(),
            transport: TransportKind::Stdio,
            command: Some("python3".into()),
            args: vec!["-u".into(), "-c".into(), script.into()],
            env: BTreeMap::new(),
            cwd: None,
            url: None,
            headers: BTreeMap::new(),
            verify_ssl: true,
            ca_file: None,
            enabled: true,
            timeout_seconds: 10.0,
            tool_prefix: None,
        };
        let client = StdioMcpClient::new(cfg);
        let tools = client.list_tools().await.unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(client.meta_snapshot().protocol_era, Some(ProtocolEra::Modern));
        assert_eq!(
            client.meta_snapshot().protocol_version.as_deref(),
            Some("2026-07-28")
        );
        let res = client
            .call_tool("echo", json!({"text": "hello"}), None)
            .await
            .unwrap();
        assert_eq!(res["content"][0]["text"], "echo:hello");
        client.close().await;
    }

    #[tokio::test]
    async fn http_legacy_2025_11_25_fallback_and_sse_call() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            for _ in 0..8 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    continue;
                }
                let raw = String::from_utf8_lossy(&buf[..n]);
                let body = raw.split("\r\n\r\n").nth(1).unwrap_or("");
                let msg: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                let mid = msg.get("id").cloned();

                let resp = match method {
                    "server/discover" => {
                        let b = serde_json::to_string(&json!({
                            "jsonrpc": "2.0",
                            "id": mid,
                            "error": {"code": -32601, "message": "Method not found"}
                        }))
                        .unwrap();
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            b.len(),
                            b
                        )
                    }
                    "initialize" => {
                        let b = serde_json::to_string(&json!({
                            "jsonrpc": "2.0",
                            "id": mid,
                            "result": {
                                "protocolVersion": "2025-11-25",
                                "capabilities": {"tools": {}},
                                "serverInfo": {"name": "mock-legacy-http", "version": "1.0"}
                            }
                        }))
                        .unwrap();
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: sess-42\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            b.len(),
                            b
                        )
                    }
                    "notifications/initialized" => {
                        "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    }
                    "tools/list" => {
                        let b = serde_json::to_string(&json!({
                            "jsonrpc": "2.0",
                            "id": mid,
                            "result": {
                                "tools": [{"name": "sse_echo", "description": "SSE echo", "inputSchema": {"type": "object", "properties": {"msg": {"type": "string"}}}}]
                            }
                        }))
                        .unwrap();
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            b.len(),
                            b
                        )
                    }
                    "tools/call" => {
                        let text = msg["params"]["arguments"]["msg"].as_str().unwrap_or("");
                        let ev = serde_json::to_string(&json!({
                            "jsonrpc": "2.0",
                            "id": mid,
                            "result": {"content": [{"type": "text", "text": format!("sse:{text}")}]}
                        }))
                        .unwrap();
                        let b = format!(": comment\ndata: {ev}\n\n");
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            b.len(),
                            b
                        )
                    }
                    _ => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string(),
                };
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let cfg = McpServerConfig {
            raw_name: "legacy_http".into(),
            name: "legacy_http".into(),
            key_hash: "0000000000000002".into(),
            transport: TransportKind::Http,
            command: None,
            args: vec![],
            env: BTreeMap::new(),
            cwd: None,
            url: Some(format!("http://{addr}/mcp")),
            headers: BTreeMap::new(),
            verify_ssl: true,
            ca_file: None,
            enabled: true,
            timeout_seconds: 10.0,
            tool_prefix: None,
        };
        let client = StreamableHttpMcpClient::new(cfg);
        let tools = client.list_tools().await.unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(client.meta_snapshot().protocol_era, Some(ProtocolEra::Legacy));
        assert_eq!(
            client.meta_snapshot().protocol_version.as_deref(),
            Some("2025-11-25")
        );
        assert_eq!(client.meta_snapshot().session_id.as_deref(), Some("sess-42"));

        let res = client
            .call_tool("sse_echo", json!({"msg": "streamed"}), None)
            .await
            .unwrap();
        assert_eq!(res["content"][0]["text"], "sse:streamed");
        client.close().await;
        server_task.abort();
    }

    #[tokio::test]
    async fn http_sse_cancellation_mid_stream_sends_cancelled_notification() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let saw_cancelled = Arc::new(AtomicBool::new(false));
        let saw_cancelled_srv = Arc::clone(&saw_cancelled);

        let server_task = tokio::spawn(async move {
            for _ in 0..8 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let saw_c = Arc::clone(&saw_cancelled_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let raw = String::from_utf8_lossy(&buf[..n]);
                    let body = raw.split("\r\n\r\n").nth(1).unwrap_or("");
                    let msg: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                    let mid = msg.get("id").cloned();

                    match method {
                        "server/discover" => {
                            let b = serde_json::to_string(&json!({
                                "jsonrpc": "2.0",
                                "id": mid,
                                "result": {
                                    "supportedVersions": ["2026-07-28"],
                                    "capabilities": {"tools": {}}
                                }
                            }))
                            .unwrap();
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                b.len(),
                                b
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                        }
                        "tools/call" => {
                            // Send SSE headers + initial keepalive, then stall mid-stream!
                            let hdr = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                            let _ = sock.write_all(hdr.as_bytes()).await;
                            let chunk = ": keepalive\n\n";
                            let framed = format!("{:x}\r\n{}\r\n", chunk.len(), chunk);
                            let _ = sock.write_all(framed.as_bytes()).await;
                            let _ = sock.flush().await;
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                        "notifications/cancelled" => {
                            saw_c.store(true, Ordering::Release);
                            let resp = "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                            let _ = sock.write_all(resp.as_bytes()).await;
                        }
                        _ => {}
                    }
                });
            }
        });

        let cfg = McpServerConfig {
            raw_name: "sse_cancel".into(),
            name: "sse_cancel".into(),
            key_hash: "0000000000000003".into(),
            transport: TransportKind::Http,
            command: None,
            args: vec![],
            env: BTreeMap::new(),
            cwd: None,
            url: Some(format!("http://{addr}/mcp")),
            headers: BTreeMap::new(),
            verify_ssl: true,
            ca_file: None,
            enabled: true,
            timeout_seconds: 10.0,
            tool_prefix: None,
        };
        let client = StreamableHttpMcpClient::new(cfg);
        client.start().await.unwrap();

        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            let _ = cancel_tx.send(());
        });

        let err = client
            .call_tool("slow_sse", json!({}), Some(&mut cancel_rx))
            .await
            .unwrap_err();
        assert!(
            matches!(err, McpError::Cancelled(_)),
            "expected McpError::Cancelled, got {err:?}"
        );
        assert!(
            saw_cancelled.load(Ordering::Acquire),
            "server should have received notifications/cancelled"
        );
        client.close().await;
        server_task.abort();
    }

    #[tokio::test]
    async fn modern_server_discover_preserves_original_rpc_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                return;
            }
            let raw = String::from_utf8_lossy(&buf[..n]);
            let body = raw.split("\r\n\r\n").nth(1).unwrap_or("");
            let msg: Value = serde_json::from_str(body).unwrap_or(Value::Null);
            let mid = msg.get("id").cloned();
            let b = serde_json::to_string(&json!({
                "jsonrpc": "2.0",
                "id": mid,
                "error": {
                    "code": -32020,
                    "message": "Custom modern auth failure",
                    "data": {"reason": "expired_token"}
                }
            }))
            .unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                b.len(),
                b
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        });

        let cfg = McpServerConfig {
            raw_name: "modern_err".into(),
            name: "modern_err".into(),
            key_hash: "0000000000000004".into(),
            transport: TransportKind::Http,
            command: None,
            args: vec![],
            env: BTreeMap::new(),
            cwd: None,
            url: Some(format!("http://{addr}/mcp")),
            headers: BTreeMap::new(),
            verify_ssl: true,
            ca_file: None,
            enabled: true,
            timeout_seconds: 5.0,
            tool_prefix: None,
        };
        let client = StreamableHttpMcpClient::new(cfg);
        let err = client.start().await.unwrap_err();
        match err {
            McpError::Rpc {
                code,
                message,
                data,
                ..
            } => {
                assert_eq!(code, -32020);
                assert_eq!(message, "Custom modern auth failure");
                assert_eq!(data, Some(json!({"reason": "expired_token"})));
            }
            other => panic!("expected preserved McpError::Rpc, got {other:?}"),
        }
        server_task.abort();
    }
}
