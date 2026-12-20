use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant, SystemTime};

use futures_util::future::join_all;
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, Notify, oneshot, watch};

use crate::attachments::{DecodedAttachment, extract_call_result};
use crate::config::{
    DEFAULT_DISCOVERY_POLL_SECONDS, LoadedConfig, clean_token, load_config, resolve_config_path,
    update_config_atomic,
};
use crate::protocol::{McpError, VirtualToolEntry, build_virtual_tools_for_server};
use crate::transport::McpClient;

const CONFIG_POLL_SECONDS: f64 = 2.0;
const DISCOVERY_RETRY_SECONDS: u64 = 60;

type ConfigCb = Arc<dyn Fn(Value) + Send + Sync>;
type CatalogCb = Arc<dyn Fn(Vec<Value>) + Send + Sync>;

struct RegistryInner {
    config_path: PathBuf,
    config_mtime: Option<SystemTime>,
    last_config_check: Option<Instant>,
    config: LoadedConfig,
    clients: BTreeMap<String, Arc<McpClient>>,
    virtual_tools: BTreeMap<String, VirtualToolEntry>,
    server_virtuals: BTreeMap<String, BTreeSet<String>>,
    next_retry_at: BTreeMap<String, Instant>,
    discovery_status: BTreeMap<String, String>,
    discovering: BTreeMap<String, (u64, watch::Receiver<bool>)>,
    closed: bool,
    initial_discovery_done: bool,
}

/// RAII guard ensuring an in-flight discovery entry is ALWAYS removed from
/// `RegistryInner::discovering` and waiters are ALWAYS notified, even on panic or early return.
struct DiscoveryGuard {
    inner: Arc<StdMutex<RegistryInner>>,
    name: String,
    token: u64,
    done_tx: watch::Sender<bool>,
    removed_from_map: bool,
}

impl Drop for DiscoveryGuard {
    fn drop(&mut self) {
        if !self.removed_from_map {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if st
                .discovering
                .get(&self.name)
                .is_some_and(|(tok, _)| *tok == self.token)
            {
                st.discovering.remove(&self.name);
            }
        }
        let _ = self.done_tx.send(true);
    }
}

pub struct McpRegistry {
    inner: Arc<StdMutex<RegistryInner>>,
    next_discovery_token: AtomicU64,
    config_write_lock: Arc<AsyncMutex<()>>,
    config_load_lock: AsyncMutex<()>,
    poll_wake: Arc<Notify>,
    poll_stop: Arc<AtomicBool>,
    poll_task: AsyncMutex<Option<tokio::task::JoinHandle<()>>>,
    on_config_change: ConfigCb,
    on_catalog_change: CatalogCb,
}

impl McpRegistry {
    pub fn new(on_config_change: ConfigCb, on_catalog_change: CatalogCb) -> Arc<Self> {
        let path = resolve_config_path();
        let initial_cfg = LoadedConfig {
            config_error: None,
            schema_mode: String::from("proxy"),
            discovery_interval_seconds: DEFAULT_DISCOVERY_POLL_SECONDS,
            servers: BTreeMap::new(),
            server_order: Vec::new(),
            skipped_servers: BTreeMap::new(),
        };
        Arc::new(Self {
            inner: Arc::new(StdMutex::new(RegistryInner {
                config_path: path,
                config_mtime: None,
                last_config_check: None,
                config: initial_cfg,
                clients: BTreeMap::new(),
                virtual_tools: BTreeMap::new(),
                server_virtuals: BTreeMap::new(),
                next_retry_at: BTreeMap::new(),
                discovery_status: BTreeMap::new(),
                discovering: BTreeMap::new(),
                closed: false,
                initial_discovery_done: false,
            })),
            next_discovery_token: AtomicU64::new(1),
            config_write_lock: Arc::new(AsyncMutex::new(())),
            config_load_lock: AsyncMutex::new(()),
            poll_wake: Arc::new(Notify::new()),
            poll_stop: Arc::new(AtomicBool::new(false)),
            poll_task: AsyncMutex::new(None),
            on_config_change,
            on_catalog_change,
        })
    }

    pub fn catalog_wire_vec(&self) -> Vec<Value> {
        let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        st.virtual_tools
            .values()
            .map(VirtualToolEntry::to_wire_json)
            .collect()
    }

    pub fn config_snapshot_json(&self) -> Value {
        let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        st.config.snapshot_json()
    }

    /// Loads config without ever starting MCP servers.
    /// Serialized by `config_load_lock` so concurrent startup callers (`driver/start` +
    /// `mcp.sync_config`) never observe an uninitialized default snapshot while the initial
    /// disk read is still in flight.
    pub async fn load_config(self: &Arc<Self>, force: bool) -> Value {
        let _load_guard = self.config_load_lock.lock().await;
        let (path, should_reload) = {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            if !force
                && let Some(last) = st.last_config_check
                && now.duration_since(last).as_secs_f64() < CONFIG_POLL_SECONDS
            {
                return st.config.snapshot_json();
            }
            let path = resolve_config_path();
            let path_changed = path != st.config_path;
            if path_changed {
                st.config_path = path.clone();
                st.config_mtime = None;
            }
            let mtime = std::fs::metadata(&path).ok().and_then(|m| m.modified().ok());
            if !force && !path_changed && st.last_config_check.is_some() && mtime == st.config_mtime {
                st.last_config_check = Some(now);
                return st.config.snapshot_json();
            }
            (path, true)
        };

        if !should_reload {
            return self.config_snapshot_json();
        }

        let mtime = std::fs::metadata(&path).ok().and_then(|m| m.modified().ok());
        let loaded = load_config(&path);

        let (clients_to_close, cfg_snap, catalog_changed, interval_changed) = {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            st.last_config_check = Some(Instant::now());
            let prev_interval = st.config.discovery_interval_seconds;

            let mut to_close: Vec<Arc<McpClient>> = Vec::new();
            let mut catalog_mutated = false;

            if loaded.config_error.is_none() {
                let old_keys: BTreeSet<String> = st.config.servers.keys().cloned().collect();
                let new_keys: BTreeSet<String> = loaded.servers.keys().cloned().collect();
                let mut affected: BTreeSet<String> = old_keys.difference(&new_keys).cloned().collect();
                for (name, new_cfg) in &loaded.servers {
                    if st.config.servers.get(name) != Some(new_cfg) {
                        affected.insert(name.clone());
                    }
                }
                for name in &affected {
                    if let Some(c) = st.clients.remove(name) {
                        to_close.push(c);
                    }
                    if remove_server_virtuals_inner(&mut st, name) {
                        catalog_mutated = true;
                    }
                    st.next_retry_at.remove(name);
                    st.discovery_status.remove(name);
                }
                st.config = loaded;
                st.config_mtime = mtime;
            } else {
                st.config.config_error = loaded.config_error;
                st.config_mtime = mtime;
            }

            let snap = st.config.snapshot_json();
            let cat_vec = if catalog_mutated {
                Some(
                    st.virtual_tools
                        .values()
                        .map(VirtualToolEntry::to_wire_json)
                        .collect::<Vec<_>>(),
                )
            } else {
                None
            };
            let iv_changed = prev_interval != st.config.discovery_interval_seconds;
            (to_close, snap, cat_vec, iv_changed)
        };

        if !clients_to_close.is_empty() {
            join_all(clients_to_close.iter().map(|c| c.close())).await;
        }
        if interval_changed {
            self.poll_wake.notify_one();
        }
        (self.on_config_change)(cfg_snap.clone());
        if let Some(cat) = catalog_changed {
            (self.on_catalog_change)(cat);
        }
        cfg_snap
    }

    pub async fn update_config_setting(
        self: &Arc<Self>,
        wire_key: &str,
        value: &Value,
    ) -> Value {
        let path = resolve_config_path();
        self.update_config_setting_at_path(&path, wire_key, value)
            .await
    }

    async fn update_config_setting_at_path(
        self: &Arc<Self>,
        path: &std::path::Path,
        wire_key: &str,
        value: &Value,
    ) -> Value {
        let _write_guard = self.config_write_lock.lock().await;
        match update_config_atomic(path, wire_key, value) {
            Ok(_) => {
                let snap = self.load_config(true).await;
                let should_start_poller = {
                    let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    st.initial_discovery_done
                        && !st.closed
                        && st.config.discovery_interval_seconds > 0
                };
                if should_start_poller {
                    self.begin_polling().await;
                }
                self.poll_wake.notify_one();
                json!({
                    "ok": true,
                    "error_code": Value::Null,
                    "error_message": Value::Null,
                    "config": snap,
                    "catalog": self.catalog_wire_vec(),
                })
            }
            Err((code, msg)) => {
                json!({
                    "ok": false,
                    "error_code": code,
                    "error_message": msg,
                    "config": self.config_snapshot_json(),
                })
            }
        }
    }

    pub async fn begin_polling(self: &Arc<Self>) {
        let mut guard = self.poll_task.lock().await;
        if let Some(ref handle) = *guard
            && !handle.is_finished()
        {
            return;
        }
        let interval = {
            let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if st.closed || st.config.discovery_interval_seconds == 0 {
                return;
            }
            st.config.discovery_interval_seconds
        };
        if interval == 0 {
            return;
        }
        let reg = Arc::clone(self);
        let handle = tokio::spawn(async move {
            reg.poll_loop().await;
        });
        *guard = Some(handle);
    }

    async fn poll_loop(self: Arc<Self>) {
        loop {
            if self.poll_stop.load(Ordering::Acquire) {
                return;
            }
            let interval = {
                let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if st.closed {
                    return;
                }
                st.config.discovery_interval_seconds
            };
            if interval == 0 {
                self.poll_wake.notified().await;
                continue;
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(interval)) => {}
                _ = self.poll_wake.notified() => {
                    if self.poll_stop.load(Ordering::Acquire) {
                        return;
                    }
                    continue;
                }
            }
            if self.poll_stop.load(Ordering::Acquire) {
                return;
            }
            let _ = self.load_config(false).await;
            let interval_now = {
                let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if st.closed {
                    return;
                }
                st.config.discovery_interval_seconds
            };
            if interval_now == 0 {
                continue;
            }
            let names: Vec<String> = {
                let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                st.config.servers.keys().cloned().collect()
            };
            let futs = names.into_iter().map(|n| {
                let reg_c = Arc::clone(&self);
                async move { reg_c.discover_server(&n, false).await }
            });
            join_all(futs).await;
        }
    }

    /// One-time lazy discovery of all enabled servers before first MCP tool use, then starts poller.
    pub async fn ensure_initial_discovery(self: &Arc<Self>) {
        let already = {
            let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            st.closed || st.initial_discovery_done
        };
        if already {
            return;
        }
        let _ = self.load_config(true).await;
        let names: Vec<String> = {
            let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if st.closed {
                return;
            }
            st.config
                .servers
                .iter()
                .filter(|(name, cfg)| {
                    cfg.enabled
                        && (!st.server_virtuals.contains_key(*name)
                            || st
                                .clients
                                .get(*name)
                                .is_some_and(|c| c.is_tools_dirty()))
                })
                .map(|(n, _)| n.clone())
                .collect()
        };
        if !names.is_empty() {
            let futs = names.into_iter().map(|n| {
                let reg_c = Arc::clone(self);
                async move { reg_c.discover_server(&n, false).await }
            });
            join_all(futs).await;
        }
        {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if st.closed {
                return;
            }
            st.initial_discovery_done = true;
        }
        self.begin_polling().await;
    }

    /// Spawns (or joins an existing) detached discovery task for `name` and returns a completion
    /// watch receiver. Dropping the returned receiver or timing out while awaiting it NEVER drops
    /// the underlying `list_tools()` / `start()` task.
    pub fn start_discover_server(
        self: &Arc<Self>,
        name: &str,
        force: bool,
    ) -> Option<watch::Receiver<bool>> {
        let now = Instant::now();
        let (cfg, client, token, done_tx, done_rx) = {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if st.closed {
                return None;
            }
            let cfg = st.config.servers.get(name)?.clone();
            if !cfg.enabled {
                let changed = remove_server_virtuals_inner(&mut st, name);
                st.discovery_status
                    .insert(name.to_string(), String::from("disabled"));
                if changed {
                    let cat: Vec<Value> = st
                        .virtual_tools
                        .values()
                        .map(VirtualToolEntry::to_wire_json)
                        .collect();
                    drop(st);
                    (self.on_catalog_change)(cat);
                }
                return None;
            }
            if let Some((_, existing_rx)) = st.discovering.get(name) {
                return Some(existing_rx.clone());
            }
            if !force
                && let Some(&retry_at) = st.next_retry_at.get(name)
                && now < retry_at
            {
                st.discovery_status
                    .insert(name.to_string(), String::from("backoff"));
                return None;
            }
            let client = st
                .clients
                .entry(name.to_string())
                .or_insert_with(|| Arc::new(McpClient::from_config(cfg.clone())))
                .clone();
            let token = self.next_discovery_token.fetch_add(1, Ordering::Relaxed);
            let (done_tx, done_rx) = watch::channel(false);
            st.discovering
                .insert(name.to_string(), (token, done_rx.clone()));
            st.discovery_status
                .insert(name.to_string(), String::from("running"));
            (cfg, client, token, done_tx, done_rx)
        };

        let reg = Arc::clone(self);
        let name_owned = name.to_string();
        tokio::spawn(async move {
            let mut guard = DiscoveryGuard {
                inner: Arc::clone(&reg.inner),
                name: name_owned.clone(),
                token,
                done_tx,
                removed_from_map: false,
            };

            let result = client.list_tools().await;

            let catalog_to_emit = {
                let mut st = reg.inner.lock().unwrap_or_else(|e| e.into_inner());
                if st
                    .discovering
                    .get(&name_owned)
                    .is_some_and(|(tok, _)| *tok == token)
                {
                    st.discovering.remove(&name_owned);
                }
                guard.removed_from_map = true;

                let same_client = st
                    .clients
                    .get(&name_owned)
                    .is_some_and(|c| Arc::ptr_eq(c, &client));
                if st.closed || !same_client || st.config.servers.get(&name_owned) != Some(&cfg) {
                    None
                } else {
                    match result {
                        Err(exc) => {
                            let msg = exc.to_string();
                            client.set_last_error(Some(msg.clone()));
                            st.next_retry_at.insert(
                                name_owned.clone(),
                                Instant::now() + Duration::from_secs(DISCOVERY_RETRY_SECONDS),
                            );
                            st.discovery_status
                                .insert(name_owned.clone(), format!("error: {msg}"));
                            None
                        }
                        Ok(raw_tools) => {
                            let previous: BTreeMap<String, VirtualToolEntry> = st
                                .server_virtuals
                                .get(&name_owned)
                                .into_iter()
                                .flatten()
                                .filter_map(|vn| {
                                    st.virtual_tools.get(vn).map(|e| (vn.clone(), e.clone()))
                                })
                                .collect();

                            remove_server_virtuals_inner(&mut st, &name_owned);
                            let existing_other: BTreeSet<String> =
                                st.virtual_tools.keys().cloned().collect();
                            let installed =
                                build_virtual_tools_for_server(&cfg, &raw_tools, &existing_other);
                            let installed_names: BTreeSet<String> =
                                installed.keys().cloned().collect();
                            for (k, v) in &installed {
                                st.virtual_tools.insert(k.clone(), v.clone());
                            }
                            st.server_virtuals
                                .insert(name_owned.clone(), installed_names);
                            st.next_retry_at.remove(&name_owned);
                            st.discovery_status.insert(
                                name_owned.clone(),
                                format!("ok: {} tool(s)", raw_tools.len()),
                            );

                            if previous != installed {
                                Some(
                                    st.virtual_tools
                                        .values()
                                        .map(VirtualToolEntry::to_wire_json)
                                        .collect::<Vec<_>>(),
                                )
                            } else {
                                None
                            }
                        }
                    }
                }
            };

            // Notify waiters only AFTER state updates are committed and `discovering` is cleared.
            drop(guard);

            if let Some(cat) = catalog_to_emit {
                (reg.on_catalog_change)(cat);
            }
        });

        Some(done_rx)
    }

    pub async fn discover_server(self: &Arc<Self>, name: &str, force: bool) {
        if let Some(mut rx) = self.start_discover_server(name, force) {
            let _ = rx.wait_for(|&done| done).await;
        }
    }

    pub async fn status_result(self: &Arc<Self>, enabled: Option<BTreeSet<String>>) -> Value {
        self.ensure_initial_discovery().await;
        let _ = self.load_config(false).await;
        let text = self.format_status_text(enabled.as_ref());
        let config_error = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .config
            .config_error
            .clone();
        json!({
            "text": text,
            "catalog": self.catalog_wire_vec(),
            "config_error": config_error,
        })
    }

    fn format_status_text(&self, enabled_set: Option<&BTreeSet<String>>) -> String {
        let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let mut lines = Vec::new();
        if let Some(ref err) = st.config.config_error {
            lines.push(format!("Config error: {}", brief(err, 200)));
        }
        for (name, cfg) in &st.config.servers {
            let client = st.clients.get(name);
            let discovery = st
                .discovery_status
                .get(name)
                .map(String::as_str)
                .unwrap_or("idle");
            let running = client.is_some_and(|c| c.is_running());
            let mut phase = if !cfg.enabled {
                String::from("disabled")
            } else if discovery == "queued" || discovery == "running" {
                String::from("discovering")
            } else if running {
                String::from("connected")
            } else {
                String::from("not connected")
            };
            if phase == "connected"
                && let Some(c) = client
                && let Some(ver) = c.meta_snapshot().protocol_version
            {
                phase.push_str(&format!(" (MCP {ver})"));
            }
            let tools = st.server_virtuals.get(name);
            let catalog = match tools {
                None => String::from("catalog not loaded"),
                Some(set) => {
                    let cached = if running { "" } else { "cached " };
                    let plural = if set.len() == 1 { "" } else { "s" };
                    format!("{} {cached}tool{plural}", set.len())
                }
            };
            let mut parts = vec![format!("{name}: {phase}"), catalog];
            if let Some(en) = enabled_set {
                let count = tools
                    .map(|t| t.iter().filter(|n| en.contains(*n)).count())
                    .unwrap_or(0);
                parts.push(format!("{count} enabled"));
            }
            if tools.is_some() && client.is_some_and(|c| c.is_tools_dirty()) {
                parts.push(String::from("catalog stale; search to refresh"));
            }
            let error = if discovery.starts_with("error:") {
                Some(discovery.to_string())
            } else {
                client.and_then(|c| c.meta_snapshot().last_error)
            };
            if let Some(err) = error {
                if err.starts_with("error:") {
                    parts.push(brief(&err, 200));
                } else {
                    parts.push(format!("error: {}", brief(&err, 200)));
                }
            }
            if let Some(&retry_at) = st.next_retry_at.get(name)
                && retry_at > now
            {
                let secs = retry_at.duration_since(now).as_secs() + 1;
                parts.push(format!("retry in {secs}s"));
            }
            lines.push(parts.join("; "));
        }
        for (raw_name, reason) in &st.config.skipped_servers {
            lines.push(format!("{raw_name}: skipped ({})", brief(reason, 200)));
        }
        if st.config.servers.is_empty() && st.config.skipped_servers.is_empty() {
            lines.push(String::from("No MCP servers configured."));
        }
        lines.join("\n")
    }

    pub async fn search_tools(
        self: &Arc<Self>,
        query: &str,
        server: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Value, String> {
        self.ensure_initial_discovery().await;
        let _ = self.load_config(false).await;

        let (names, to_discover): (Vec<String>, Vec<String>) = {
            let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let names = if let Some(srv) = server {
                let clean = clean_token(srv);
                if !st.config.servers.contains_key(&clean) {
                    return Err(format!("unknown MCP server '{srv}'"));
                }
                vec![clean]
            } else {
                st.config.servers.keys().cloned().collect()
            };
            let discover: Vec<String> = names
                .iter()
                .filter(|n| {
                    st.config.servers.get(*n).is_some_and(|c| c.enabled)
                        && (!st.server_virtuals.contains_key(*n)
                            || st.clients.get(*n).is_some_and(|c| c.is_tools_dirty()))
                })
                .cloned()
                .collect();
            (names, discover)
        };

        if !to_discover.is_empty() {
            let waiters: Vec<_> = to_discover
                .iter()
                .filter_map(|n| self.start_discover_server(n, false))
                .map(|mut rx| async move {
                    let _ = rx.wait_for(|&done| done).await;
                })
                .collect();
            if !waiters.is_empty() {
                let _ = tokio::time::timeout(Duration::from_secs(1), join_all(waiters)).await;
            }
        }

        let terms: Vec<String> = query
            .split_whitespace()
            .map(|t| t.to_ascii_lowercase())
            .collect();

        let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let name_set: BTreeSet<&str> = names.iter().map(String::as_str).collect();
        let mut matches: Vec<Value> = Vec::new();
        for tool in st.virtual_tools.values() {
            if !name_set.contains(tool.server_name.as_str()) {
                continue;
            }
            let hay = format!(
                "{} {} {} {}",
                tool.virtual_name, tool.server_name, tool.tool_name, tool.description
            )
            .to_ascii_lowercase();
            if !terms.iter().all(|t| hay.contains(t.as_str())) {
                continue;
            }
            let desc: String = tool.description.chars().take(320).collect();
            matches.push(json!({
                "name": tool.virtual_name,
                "server": tool.server_name,
                "tool": tool.tool_name,
                "description": desc,
            }));
        }
        let total = matches.len();
        let page: Vec<Value> = matches.into_iter().skip(offset).take(limit).collect();
        let next_offset = if offset + limit < total {
            Some(offset + limit)
        } else {
            None
        };
        let mut discovery = serde_json::Map::new();
        for n in &names {
            if let Some(cfg) = st.config.servers.get(n) {
                let status = if !cfg.enabled {
                    "disabled"
                } else {
                    st.discovery_status
                        .get(n)
                        .map(String::as_str)
                        .unwrap_or("idle")
                };
                discovery.insert(n.clone(), Value::String(status.to_string()));
            }
        }
        let catalog: Vec<Value> = st
            .virtual_tools
            .values()
            .map(VirtualToolEntry::to_wire_json)
            .collect();

        Ok(json!({
            "matches": page,
            "total": total,
            "next_offset": next_offset,
            "discovery": Value::Object(discovery),
            "config_error": st.config.config_error,
            "catalog": catalog,
        }))
    }

    pub async fn call_virtual_tool(
        self: &Arc<Self>,
        virtual_name: &str,
        arguments: Value,
        cancel_rx: Option<&mut oneshot::Receiver<()>>,
    ) -> Result<(String, bool, Vec<DecodedAttachment>, Vec<Value>), McpError> {
        self.ensure_initial_discovery().await;

        let (mapping, client) = {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if st.closed {
                return Ok((
                    String::from("ERROR: MCP client registry is closed."),
                    true,
                    Vec::new(),
                    Vec::new(),
                ));
            }
            let Some(mapping) = st.virtual_tools.get(virtual_name).cloned() else {
                let cat = st
                    .virtual_tools
                    .values()
                    .map(VirtualToolEntry::to_wire_json)
                    .collect();
                return Ok((
                    format!(
                        "ERROR: unknown MCP virtual tool '{virtual_name}'. Run mcp_list_tools and mcp_status."
                    ),
                    true,
                    Vec::new(),
                    cat,
                ));
            };
            let Some(cfg) = st.config.servers.get(&mapping.server_name).cloned() else {
                let cat = st
                    .virtual_tools
                    .values()
                    .map(VirtualToolEntry::to_wire_json)
                    .collect();
                return Ok((
                    format!(
                        "ERROR: MCP server '{}' is no longer configured or enabled.",
                        mapping.server_name
                    ),
                    true,
                    Vec::new(),
                    cat,
                ));
            };
            if !cfg.enabled {
                let cat = st
                    .virtual_tools
                    .values()
                    .map(VirtualToolEntry::to_wire_json)
                    .collect();
                return Ok((
                    format!(
                        "ERROR: MCP server '{}' is no longer configured or enabled.",
                        mapping.server_name
                    ),
                    true,
                    Vec::new(),
                    cat,
                ));
            }
            let client = st
                .clients
                .entry(mapping.server_name.clone())
                .or_insert_with(|| Arc::new(McpClient::from_config(cfg)))
                .clone();
            (mapping, client)
        };

        match client
            .call_tool(&mapping.tool_name, arguments, cancel_rx)
            .await
        {
            Ok(result) => {
                let (text, atts) =
                    extract_call_result(&mapping.server_name, &mapping.tool_name, &result);
                let is_error =
                    text.starts_with("ERROR:") || text.starts_with("MCP TOOL ERROR");
                Ok((text, is_error, atts, self.catalog_wire_vec()))
            }
            Err(e @ McpError::Cancelled(_)) => Err(e),
            Err(exc) => {
                let msg = exc.to_string();
                client.set_last_error(Some(msg.clone()));
                Ok((
                    format!(
                        "ERROR: MCP tool {}/{} failed: {msg}",
                        mapping.server_name, mapping.tool_name
                    ),
                    true,
                    Vec::new(),
                    self.catalog_wire_vec(),
                ))
            }
        }
    }

    /// Fast parallel shutdown of all servers (fits well within ~350ms).
    pub async fn close_all(&self) {
        self.poll_stop.store(true, Ordering::Release);
        self.poll_wake.notify_waiters();
        if let Some(handle) = self.poll_task.lock().await.take() {
            handle.abort();
        }
        let clients: Vec<Arc<McpClient>> = {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            st.closed = true;
            std::mem::take(&mut st.clients).into_values().collect()
        };
        if !clients.is_empty() {
            join_all(clients.iter().map(|c| c.close())).await;
        }
    }
}

fn remove_server_virtuals_inner(st: &mut RegistryInner, server_name: &str) -> bool {
    let Some(names) = st.server_virtuals.remove(server_name) else {
        return false;
    };
    let mut removed_any = false;
    for vn in names {
        if st.virtual_tools.remove(&vn).is_some() {
            removed_any = true;
        }
    }
    removed_any
}

fn brief(text: &str, limit: usize) -> String {
    let collapsed: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= limit {
        return collapsed;
    }
    let keep = limit.saturating_sub(1);
    let prefix: String = collapsed.chars().take(keep).collect();
    format!("{}…", prefix.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{McpServerConfig, TransportKind};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn detached_discovery_survives_caller_timeout_and_clears_discovering() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            for _ in 0..4 {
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

                let b = match method {
                    "server/discover" => {
                        tokio::time::sleep(Duration::from_millis(120)).await;
                        serde_json::to_string(&json!({
                            "jsonrpc": "2.0",
                            "id": mid,
                            "result": {
                                "supportedVersions": ["2026-07-28"],
                                "capabilities": {"tools": {}}
                            }
                        }))
                        .unwrap()
                    }
                    "tools/list" => {
                        tokio::time::sleep(Duration::from_millis(120)).await;
                        serde_json::to_string(&json!({
                            "jsonrpc": "2.0",
                            "id": mid,
                            "result": {
                                "tools": [{"name": "ping", "description": "Slow discovered ping"}]
                            }
                        }))
                        .unwrap()
                    }
                    _ => continue,
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    b.len(),
                    b
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let reg = McpRegistry::new(Arc::new(|_| {}), Arc::new(|_| {}));
        {
            let mut st = reg.inner.lock().unwrap();
            st.config.servers.insert(
                "slow".into(),
                McpServerConfig {
                    raw_name: "slow".into(),
                    name: "slow".into(),
                    key_hash: "0000000000000010".into(),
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
                },
            );
            st.config.server_order.push("slow".into());
        }

        // Caller times out after 30ms — must NOT drop the detached discovery task!
        let timed_out = tokio::time::timeout(
            Duration::from_millis(30),
            reg.discover_server("slow", false),
        )
        .await
        .is_err();
        assert!(timed_out, "caller should time out while server discovery is still running");

        // Second caller joins the same in-flight detached task and awaits completion cleanly.
        reg.discover_server("slow", false).await;

        let (still_discovering, tool_count) = {
            let st = reg.inner.lock().unwrap();
            (st.discovering.contains_key("slow"), st.virtual_tools.len())
        };
        assert!(!still_discovering, "discovering must be cleared once task finishes");
        assert_eq!(tool_count, 1, "detached discovery must populate catalog after caller timeout");

        reg.close_all().await;
        server_task.abort();
    }

    #[tokio::test]
    async fn concurrent_update_config_setting_writes_do_not_clobber_each_other() {
        let dir = std::env::temp_dir().join(format!(
            "azo_mcp_concurrent_cfg_test_{}",
            std::process::id()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("mcp_servers.json");
        std::fs::write(
            &path,
            r#"{
  "schema_mode": "proxy",
  "discovery_interval_seconds": 120,
  "mcpServers": {
    "demo": {
      "command": "echo",
      "args": ["hi"],
      "enabled": true,
      "timeout_seconds": 15
    }
  }
}"#,
        )
        .unwrap();

        let hash = crate::config::server_key_hash("demo");
        let reg = McpRegistry::new(Arc::new(|_| {}), Arc::new(|_| {}));

        let r1 = Arc::clone(&reg);
        let p1 = path.clone();
        let r2 = Arc::clone(&reg);
        let p2 = path.clone();
        let r3 = Arc::clone(&reg);
        let p3 = path.clone();
        let timeout_key = format!("mcp.server_{hash}.timeout_seconds");

        let v1 = json!("native");
        let v2 = json!(240);
        let v3 = json!(42);
        let (res1, res2, res3) = tokio::join!(
            r1.update_config_setting_at_path(&p1, "mcp.schema_mode", &v1),
            r2.update_config_setting_at_path(&p2, "mcp.discovery_interval_seconds", &v2),
            r3.update_config_setting_at_path(&p3, &timeout_key, &v3),
        );
        assert_eq!(res1["ok"], true);
        assert_eq!(res2["ok"], true);
        assert_eq!(res3["ok"], true);

        let disk: Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(disk["schema_mode"], "native");
        assert_eq!(disk["discovery_interval_seconds"], 240);
        assert_eq!(disk["mcpServers"]["demo"]["timeout_seconds"], 42);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
