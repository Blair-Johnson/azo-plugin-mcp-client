#![forbid(unsafe_code)]

mod attachments;
mod config;
mod protocol;
mod registry;
mod transport;

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64_STANDARD;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};

use crate::attachments::{DecodedAttachment, StoredAttachment};
use crate::protocol::McpError;
use crate::registry::McpRegistry;

const DRIVER_EFFECTS: &[&str] = &[
    "mcp.sync_config",
    "mcp.update_config",
    "mcp.init",
    "mcp.status",
    "mcp.search",
    "mcp.call_tool",
];

const MAX_INLINE_BLOB_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
struct HostBridge {
    out_tx: mpsc::UnboundedSender<String>,
    pending_host_calls: Arc<StdMutex<HashMap<String, oneshot::Sender<Value>>>>,
    next_call_id: Arc<AtomicU64>,
    scratch_dir: Option<PathBuf>,
    blob_file_seq: Arc<AtomicU64>,
}

impl HostBridge {
    fn new(out_tx: mpsc::UnboundedSender<String>) -> Self {
        let scratch_dir = std::env::var("AZO_PLUGIN_SCRATCH_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from);
        Self {
            out_tx,
            pending_host_calls: Arc::new(StdMutex::new(HashMap::new())),
            next_call_id: Arc::new(AtomicU64::new(1)),
            scratch_dir,
            blob_file_seq: Arc::new(AtomicU64::new(1)),
        }
    }

    fn send_json(&self, val: &Value) {
        if let Ok(mut s) = serde_json::to_string(val) {
            s.push('\n');
            let _ = self.out_tx.send(s);
        }
    }

    fn send_terminal(&self, op_id: &str, effect_id: &str, outcome: Value) {
        self.send_json(&json!({
            "jsonrpc": "2.0",
            "method": "driver/terminal",
            "params": {
                "op_id": op_id,
                "effect_id": effect_id,
                "outcome": outcome,
            }
        }));
    }

    fn complete_host_reply(&self, id_str: &str, msg: Value) {
        let tx = self
            .pending_host_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id_str);
        if let Some(tx) = tx {
            let _ = tx.send(msg);
        }
    }

    async fn call_host(&self, method: &str, params: Value) -> Result<Value, String> {
        let seq = self.next_call_id.fetch_add(1, Ordering::Relaxed);
        let id_str = format!("drv-{seq}");
        let (tx, rx) = oneshot::channel::<Value>();
        self.pending_host_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id_str.clone(), tx);

        self.send_json(&json!({
            "jsonrpc": "2.0",
            "id": id_str,
            "method": method,
            "params": params,
        }));

        match tokio::time::timeout(Duration::from_secs(15), rx).await {
            Ok(Ok(reply)) => {
                if let Some(err) = reply.get("error") {
                    Err(format!("{method} RPC error: {err}"))
                } else {
                    Ok(reply.get("result").cloned().unwrap_or(Value::Null))
                }
            }
            Ok(Err(_)) => Err(format!("{method} host channel closed")),
            Err(_) => {
                self.pending_host_calls
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&id_str);
                Err(format!("{method} timed out"))
            }
        }
    }

    fn post_ingress_fire_and_forget(
        &self,
        message_id: &str,
        payload: Value,
        coalesce_key: Option<&str>,
    ) {
        let bridge = self.clone();
        let mid = message_id.to_string();
        let ck = coalesce_key.map(String::from);
        tokio::spawn(async move {
            let mut params = serde_json::Map::new();
            params.insert("message_id".into(), Value::String(mid));
            params.insert("payload".into(), payload);
            if let Some(k) = ck {
                params.insert("coalesce_key".into(), Value::String(k));
            }
            let _ = bridge
                .call_host("driver/post_ingress", Value::Object(params))
                .await;
        });
    }

    async fn put_attachment_blob(&self, att: &DecodedAttachment) -> Result<StoredAttachment, String> {
        let mut scratch_file: Option<PathBuf> = None;
        let params = if att.data.len() <= MAX_INLINE_BLOB_BYTES {
            json!({ "base64": B64_STANDARD.encode(&att.data) })
        } else {
            let dir = self
                .scratch_dir
                .as_ref()
                .ok_or_else(|| String::from("AZO_PLUGIN_SCRATCH_DIR not configured for large blob"))?;
            let seq = self.blob_file_seq.fetch_add(1, Ordering::Relaxed);
            let file_path = dir.join(format!("mcp-blob-{}-{seq}.bin", std::process::id()));
            tokio::fs::write(&file_path, &att.data)
                .await
                .map_err(|e| format!("failed to write scratch blob file: {e}"))?;
            let params = json!({
                "path": file_path.to_string_lossy(),
                "delete_after": true,
            });
            scratch_file = Some(file_path);
            params
        };

        let res = match self.call_host("driver/blob_put", params).await {
            Ok(r) => r,
            Err(e) => {
                if let Some(ref p) = scratch_file {
                    let _ = tokio::fs::remove_file(p).await;
                }
                return Err(e);
            }
        };
        if res.get("ok").and_then(Value::as_bool) != Some(true) {
            if let Some(ref p) = scratch_file {
                let _ = tokio::fs::remove_file(p).await;
            }
            let reason = res
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("blob_put failed");
            return Err(format!("driver/blob_put rejected: {reason}"));
        }
        let digest = match res.get("digest").and_then(Value::as_str) {
            Some(d) => d.to_string(),
            None => {
                if let Some(ref p) = scratch_file {
                    let _ = tokio::fs::remove_file(p).await;
                }
                return Err(String::from("driver/blob_put missing digest"));
            }
        };
        let size_bytes = res
            .get("byte_len")
            .and_then(Value::as_u64)
            .unwrap_or(att.data.len() as u64);

        Ok(StoredAttachment {
            digest,
            mime_type: att.media_type.clone(),
            filename: att.filename.clone(),
            size_bytes,
            source_path: if att.source_path.is_empty() {
                None
            } else {
                Some(att.source_path.clone())
            },
        })
    }
}

#[tokio::main]
async fn main() {
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();

    // Dedicated stdout writer task
    let writer_task = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(line) = out_rx.recv().await {
            if stdout.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if stdout.flush().await.is_err() {
                break;
            }
        }
    });

    let bridge = HostBridge::new(out_tx.clone());

    let bridge_cfg = bridge.clone();
    let bridge_cat = bridge.clone();
    let registry = McpRegistry::new(
        Arc::new(move |cfg_snap| {
            bridge_cfg.post_ingress_fire_and_forget(
                "mcp.config_updated",
                cfg_snap,
                Some("mcp.config"),
            );
        }),
        Arc::new(move |tools| {
            bridge_cat.post_ingress_fire_and_forget(
                "mcp.catalog_updated",
                json!({ "tools": tools }),
                Some("mcp.catalog"),
            );
        }),
    );

    let active_cancels: Arc<StdMutex<HashMap<String, oneshot::Sender<()>>>> =
        Arc::new(StdMutex::new(HashMap::new()));

    let mut stdin_reader = BufReader::new(tokio::io::stdin());
    let mut line = String::new();

    loop {
        line.clear();
        match stdin_reader.read_line(&mut line).await {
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

                // Case 1: Host -> Driver response to our `driver/post_ingress` or `driver/blob_put`
                if !obj.contains_key("method") {
                    if let Some(id_str) = obj.get("id").and_then(Value::as_str).map(String::from) {
                        bridge.complete_host_reply(&id_str, msg);
                    }
                    continue;
                }

                let method = obj
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let rpc_id = obj.get("id").cloned();
                let params = obj.get("params").cloned().unwrap_or(Value::Null);

                match method {
                    "initialize" | "driver/initialize" => {
                        if let Some(id) = rpc_id {
                            bridge.send_json(&json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "protocol_version": 1,
                                    "effects": DRIVER_EFFECTS,
                                }
                            }));
                        }
                    }
                    "driver/start" => {
                        let reg_c = Arc::clone(&registry);
                        tokio::spawn(async move {
                            // Loads config without starting MCP servers; callback pushes mcp.config_updated!
                            let _ = reg_c.load_config(true).await;
                        });
                    }
                    "driver/execute" => {
                        let op_id = params
                            .get("op_id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let effect_id = params
                            .get("effect_id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let req = params.get("req").cloned().unwrap_or(Value::Null);

                        if let Some(id) = rpc_id {
                            if !DRIVER_EFFECTS.contains(&effect_id.as_str()) {
                                bridge.send_json(&json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "error": {
                                        "code": -32601,
                                        "message": format!("unsupported effect '{effect_id}'")
                                    }
                                }));
                                continue;
                            }
                            bridge.send_json(&json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "ok": true }
                            }));
                        }

                        let (cancel_tx, cancel_rx) = oneshot::channel::<()>();
                        active_cancels
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(op_id.clone(), cancel_tx);

                        let reg_c = Arc::clone(&registry);
                        let bridge_c = bridge.clone();
                        let cancels_c = Arc::clone(&active_cancels);
                        tokio::spawn(async move {
                            execute_effect(reg_c, bridge_c, op_id.clone(), effect_id, req, cancel_rx)
                                .await;
                            cancels_c
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&op_id);
                        });
                    }
                    "driver/cancel" => {
                        if let Some(op_id) = params.get("op_id").and_then(Value::as_str)
                            && let Some(tx) = active_cancels
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(op_id)
                        {
                            let _ = tx.send(());
                        }
                    }
                    "driver/reconcile" => {
                        if let Some(id) = rpc_id {
                            let ops = params
                                .get("ops")
                                .and_then(Value::as_array)
                                .map(Vec::as_slice)
                                .unwrap_or(&[]);
                            let results: Vec<Value> = ops
                                .iter()
                                .filter_map(|item| {
                                    let op_id = item.get("op_id")?.as_str()?;
                                    Some(json!({
                                        "op_id": op_id,
                                        "status": "interrupted"
                                    }))
                                })
                                .collect();
                            bridge.send_json(&json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "results": results }
                            }));
                        }
                    }
                    "driver/close" => {
                        break;
                    }
                    other => {
                        if let Some(id) = rpc_id {
                            bridge.send_json(&json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": {
                                    "code": -32601,
                                    "message": format!("unknown driver method '{other}'")
                                }
                            }));
                        }
                    }
                }
            }
        }
    }

    // Cancel all in-flight operations and tear down all MCP servers in parallel!
    let pending: Vec<oneshot::Sender<()>> = active_cancels
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .drain()
        .map(|(_, tx)| tx)
        .collect();
    for tx in pending {
        let _ = tx.send(());
    }

    registry.close_all().await;
    drop(out_tx);
    drop(bridge);
    let _ = tokio::time::timeout(Duration::from_millis(100), writer_task).await;
}

async fn execute_effect(
    registry: Arc<McpRegistry>,
    bridge: HostBridge,
    op_id: String,
    effect_id: String,
    req: Value,
    mut cancel_rx: oneshot::Receiver<()>,
) {
    let outcome = match effect_id.as_str() {
        "mcp.sync_config" => {
            let force = req.get("force").and_then(Value::as_bool).unwrap_or(false);
            let mut snap = registry.load_config(force).await;
            if let Some(obj) = snap.as_object_mut() {
                obj.insert("catalog".into(), Value::Array(registry.catalog_wire_vec()));
            }
            json!({ "status": "completed", "res": snap })
        }
        "mcp.update_config" => {
            let wire_key = req
                .get("wire_key")
                .and_then(Value::as_str)
                .unwrap_or("");
            let value = req.get("value").cloned().unwrap_or(Value::Null);
            let res = registry.update_config_setting(wire_key, &value).await;
            json!({ "status": "completed", "res": res })
        }
        "mcp.init" => {
            tokio::select! {
                _ = registry.ensure_initial_discovery() => {
                    let config_error = registry.config_snapshot_json().get("config_error").cloned().unwrap_or(Value::Null);
                    json!({
                        "status": "completed",
                        "res": {
                            "catalog": registry.catalog_wire_vec(),
                            "config_error": config_error,
                        }
                    })
                }
                _ = &mut cancel_rx => {
                    json!({ "status": "cancelled" })
                }
            }
        }
        "mcp.status" => {
            let enabled: Option<BTreeSet<String>> = req
                .get("enabled")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(String::from)
                        .collect()
                });
            tokio::select! {
                res = registry.status_result(enabled) => {
                    json!({ "status": "completed", "res": res })
                }
                _ = &mut cancel_rx => {
                    json!({ "status": "cancelled" })
                }
            }
        }
        "mcp.search" => {
            let query = req.get("query").and_then(Value::as_str).unwrap_or("");
            let server = req.get("server").and_then(Value::as_str);
            let limit = req
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(20)
                .clamp(1, 50) as usize;
            let offset = req.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            tokio::select! {
                res = registry.search_tools(query, server, limit, offset) => {
                    match res {
                        Ok(val) => json!({ "status": "completed", "res": val }),
                        Err(e) => json!({ "status": "failed", "source": "driver", "error": e }),
                    }
                }
                _ = &mut cancel_rx => {
                    json!({ "status": "cancelled" })
                }
            }
        }
        "mcp.call_tool" => {
            let virtual_name = req
                .get("virtual_name")
                .and_then(Value::as_str)
                .unwrap_or("");
            let arguments = req
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));

            match registry
                .call_virtual_tool(virtual_name, arguments, Some(&mut cancel_rx))
                .await
            {
                Ok((mut text, is_error, decoded_atts, catalog)) => {
                    let mut stored: Vec<Value> = Vec::new();
                    for att in &decoded_atts {
                        match bridge.put_attachment_blob(att).await {
                            Ok(s) => stored.push(s.to_json()),
                            Err(e) => {
                                text.push_str(&format!("\n[attachment upload failed: {e}]"));
                            }
                        }
                    }
                    json!({
                        "status": "completed",
                        "res": {
                            "text": text,
                            "is_error": is_error,
                            "catalog": catalog,
                            "attachments": stored,
                        }
                    })
                }
                Err(McpError::Cancelled(_)) => {
                    json!({ "status": "cancelled" })
                }
                Err(e) => {
                    json!({ "status": "failed", "source": "driver", "error": e.to_string() })
                }
            }
        }
        other => {
            json!({
                "status": "failed",
                "source": "driver",
                "error": format!("unknown effect '{other}'")
            })
        }
    };

    bridge.send_terminal(&op_id, &effect_id, outcome);
}
