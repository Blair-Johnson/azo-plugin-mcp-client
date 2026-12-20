use std::collections::BTreeMap;

use azo_plugin_sdk::{
    CONTROL_CONTINUE, CONTROL_STOP, JsonValue, UniqueId, cancel, decode_base64, emit_deferred_json,
    emit_json, encode_base64, has_tag, json_i64, json_obj, json_str, json_u64, parse_json,
    parse_json_str, query_json, stringify_json, submit_json, write_output_json,
};

use crate::schema::{
    MAX_DUMP_SCHEMA_CHARS, brief, clean_token, format_compact_schema, format_detach_message,
    format_interrupt_header, format_mcp_interrupt, format_search_result, pretty_json,
    resolve_invoke_target, schema_fingerprint, validate_tool_args,
};
use crate::state::{
    ActiveCall, DEFAULT_CALL_WAIT_MS, DetachedOp, McpCatalog, McpRuntime, McpState,
    PendingSettingWrite, SchemaDumpRec, StoredAttachment, is_reserved_control_name,
};

pub const OWNER_COORDINATOR: &str = "coordinator";

// --- Shared Helpers used by both Coordinator and VirtualRouter ---

pub fn resolve_call_wait_ms() -> u64 {
    match query_json("l1.config.resolve", &json_str("mcp.call_wait_ms")) {
        Ok(JsonValue::Object(ref map)) => {
            if map.get("type").and_then(JsonValue::as_str) == Some("int")
                && let Some(v) = map.get("v").and_then(JsonValue::as_i64)
                && v >= 0
            {
                return v as u64;
            }
            DEFAULT_CALL_WAIT_MS
        }
        _ => DEFAULT_CALL_WAIT_MS,
    }
}

pub fn maybe_start_timer() -> Option<String> {
    let wait_ms = resolve_call_wait_ms();
    if wait_ms == 0 {
        return None;
    }
    submit_json("l1.timer.sleep", &json_u64(wait_ms))
        .ok()
        .map(|uid| uid.to_wire())
}

pub fn cancel_wire_op(op_id: &str) {
    if let Some(uid) = UniqueId::from_wire(op_id) {
        let _ = cancel(uid);
    }
}

pub fn emit_tools_accepted(batch_id: &str, call_index: usize) {
    let _ = emit_json(
        "l1.tools.accepted",
        &json_obj([
            ("batch_id", json_str(batch_id)),
            ("call_index", json_u64(call_index as u64)),
        ]),
    );
}

pub fn emit_tools_finished_text(
    batch_id: &str,
    call_id: &str,
    call_index: usize,
    text: &str,
    is_error: bool,
) {
    let parts = vec![json_obj([("kind", json_str("text")), ("text", json_str(text))])];
    emit_tools_finished_parts(batch_id, call_id, call_index, parts, is_error);
}

pub fn emit_tools_finished_parts(
    batch_id: &str,
    call_id: &str,
    call_index: usize,
    content: Vec<JsonValue>,
    is_error: bool,
) {
    let _ = emit_json(
        "l1.tools.finished",
        &json_obj([
            ("batch_id", json_str(batch_id)),
            ("call_id", json_str(call_id)),
            ("call_index", json_u64(call_index as u64)),
            (
                "outcome",
                json_obj([
                    ("kind", json_str("output")),
                    ("content", JsonValue::Array(content)),
                    ("is_error", JsonValue::Bool(is_error)),
                ]),
            ),
            ("meta", JsonValue::Object(BTreeMap::new())),
        ]),
    );
}

pub fn emit_tools_finished_cancelled(
    batch_id: &str,
    call_id: &str,
    call_index: usize,
    reason: &str,
) {
    let _ = emit_json(
        "l1.tools.finished",
        &json_obj([
            ("batch_id", json_str(batch_id)),
            ("call_id", json_str(call_id)),
            ("call_index", json_u64(call_index as u64)),
            (
                "outcome",
                json_obj([
                    ("kind", json_str("cancelled")),
                    ("reason", json_str(reason)),
                ]),
            ),
            ("meta", JsonValue::Object(BTreeMap::new())),
        ]),
    );
}

pub fn register_attachments(atts: &[StoredAttachment]) {
    for att in atts {
        let _ = emit_json("l1.attachments.register", &att.to_register_payload());
    }
}

pub fn enqueue_mcp_interrupt(body: &str, atts: &[StoredAttachment]) {
    let mut metadata = BTreeMap::new();
    if !atts.is_empty() {
        let arr = JsonValue::Array(atts.iter().map(StoredAttachment::to_interrupt_meta_json).collect());
        let encoded = encode_base64(stringify_json(&arr).as_bytes());
        metadata.insert(String::from("attachments"), json_str(encoded));
    }
    let _ = emit_json(
        "l1.interrupts.enqueue",
        &json_obj([
            ("channel", json_str("mcp")),
            ("source", json_str("mcp_completion")),
            ("body", json_str(body)),
            ("metadata", JsonValue::Object(metadata)),
        ]),
    );
}

pub fn parse_call_attachments(res: &JsonValue) -> Vec<StoredAttachment> {
    res.get("attachments")
        .and_then(JsonValue::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(StoredAttachment::from_json)
                .collect()
        })
        .unwrap_or_default()
}

pub fn maybe_update_catalog_from_field(res: &JsonValue, field: &str) -> Option<McpCatalog> {
    let arr = res.get(field)?.as_array()?;
    let mut cat = McpCatalog::load();
    cat.update_from_wire_array(arr);
    cat.save();
    Some(cat)
}

pub fn handle_timer_detach(op_id_str: &str, frame: &JsonValue, owner: &str) {
    if frame.get("kind").and_then(JsonValue::as_str) != Some("terminal") {
        return;
    }
    let status = frame
        .get("outcome")
        .and_then(|o| o.get("status"))
        .and_then(JsonValue::as_str);
    if status != Some("completed") {
        return;
    }
    let mut rt = McpRuntime::load();
    let Some(pos) = rt
        .active_calls
        .iter()
        .position(|c| c.owner == owner && c.timer_op_id.as_deref() == Some(op_id_str))
    else {
        return;
    };
    let call = rt.active_calls.remove(pos);
    let invocation_id = rt.alloc_invocation_id();
    let detach_msg = format_detach_message(&call.tool_name, &call.args, &call.phase, &invocation_id);
    rt.detached_ops.insert(
        call.op_id.clone(),
        DetachedOp {
            tool_name: call.tool_name.clone(),
            args: call.args.clone(),
            phase: call.phase.clone(),
            schema_mode: rt.effective_schema_mode.clone(),
            virtual_name: call.virtual_name.clone(),
            invocation_id,
        },
    );
    rt.save();
    // Do NOT cancel call.op_id; let it run to completion and deliver via interrupt!
    emit_tools_finished_text(
        &call.batch_id,
        &call.call_id,
        call.call_index,
        &detach_msg,
        false,
    );
}

pub fn coordinator_tool_access(name: &str, effective_schema_mode: &str) -> Option<&'static str> {
    let is_native = effective_schema_mode == "native";
    match name {
        "mcp_status" | "mcp_list_tools" => Some("read_only"),
        "mcp_tool_schema" if !is_native => Some("read_only"),
        "mcp_call_tool" if !is_native => Some("exclusive"),
        "mcp_enable_tool" if is_native => Some("exclusive"),
        _ => None,
    }
}

pub fn turn_blockers_for_runtime(rt: &McpRuntime) -> JsonValue {
    if !rt.config_loaded {
        JsonValue::Array(vec![json_obj([
            ("source", json_str("mcp")),
            ("reason", json_str("loading MCP configuration")),
        ])])
    } else {
        JsonValue::Array(Vec::new())
    }
}

fn maybe_emit_pacing_check() {
    if !has_tag("l1.turn_loop") {
        return;
    }
    let parked = query_json("l1.turn.active_llm", &JsonValue::Null)
        .ok()
        .and_then(|v| v.get("parked").cloned())
        .is_some_and(|p| !matches!(p, JsonValue::Null));
    if !parked {
        let _ = emit_deferred_json("l1.turn.pacing_check", &JsonValue::Null);
    }
}

// --- Coordinator Queries ---

pub fn on_query(query_idx: i32, input: &JsonValue) -> i32 {
    match query_idx {
        0 => query_tools_catalog(),
        1 => query_tools_access(input),
        2 => query_tools_active_calls(),
        3 => query_config_specs(),
        4 => query_config_validate(input),
        5 => query_format_interrupt_channel(input),
        6 => query_setting_ui_meta(),
        7 => query_slash_commands_list(),
        8 => query_turn_blockers(),
        _ => CONTROL_CONTINUE,
    }
}

fn query_turn_blockers() -> i32 {
    let rt = McpRuntime::load();
    write_output_json(&turn_blockers_for_runtime(&rt));
    CONTROL_CONTINUE
}

fn query_tools_catalog() -> i32 {
    let rt = McpRuntime::load();
    let is_native = rt.effective_schema_mode == "native";
    let mut specs = Vec::new();

    // mcp_status
    let status_desc = if is_native {
        "Summarize MCP server availability, protocol, discovered/enabled tool counts, and actionable errors. Use mcp_list_tools to find endpoint names."
    } else {
        "Summarize MCP server availability, protocol, discovered tool counts, and actionable errors. Use mcp_list_tools to find endpoint names."
    };
    specs.push(json_obj([
        ("name", json_str("mcp_status")),
        ("description", json_str(status_desc)),
        (
            "parameters_json",
            json_str(r#"{"type":"object","properties":{}}"#),
        ),
        ("default_access", json_str("read_only")),
    ]));

    // mcp_list_tools
    let list_desc = if is_native {
        "Find configured MCP endpoints by names/descriptions without loading their schemas. Discovers missing catalogs with a bounded wait. Enable exact returned names with mcp_enable_tool before calling them."
    } else {
        "Find configured MCP endpoints by names/descriptions without loading their schemas. Discovers missing catalogs with a bounded wait. Call endpoints with mcp_call_tool; inspect full input schemas with mcp_tool_schema."
    };
    let list_params = json_obj([
        ("type", json_str("object")),
        (
            "properties",
            json_obj([
                (
                    "query",
                    json_obj([
                        ("type", json_str("string")),
                        (
                            "description",
                            json_str("Case-insensitive words to match; empty lists the catalog."),
                        ),
                    ]),
                ),
                (
                    "server",
                    json_obj([
                        (
                            "type",
                            JsonValue::Array(vec![json_str("string"), json_str("null")]),
                        ),
                        (
                            "description",
                            json_str("Optional configured server name."),
                        ),
                    ]),
                ),
                (
                    "limit",
                    json_obj([
                        ("type", json_str("integer")),
                        ("minimum", json_u64(1)),
                        ("maximum", json_u64(50)),
                        ("description", json_str("Results per page; default 20.")),
                    ]),
                ),
                (
                    "offset",
                    json_obj([
                        ("type", json_str("integer")),
                        ("minimum", json_u64(0)),
                        (
                            "description",
                            json_str("Page offset; default 0. Use the next offset shown when more matches are available."),
                        ),
                    ]),
                ),
            ]),
        ),
    ]);
    specs.push(json_obj([
        ("name", json_str("mcp_list_tools")),
        ("description", json_str(list_desc)),
        ("parameters_json", json_str(stringify_json(&list_params))),
        ("default_access", json_str("read_only")),
    ]));

    if is_native {
        let enable_params = json_obj([
            ("type", json_str("object")),
            (
                "properties",
                json_obj([(
                    "tool",
                    json_obj([
                        ("type", json_str("array")),
                        ("items", json_obj([("type", json_str("string"))])),
                        (
                            "description",
                            json_str("Exact endpoint names returned by mcp_list_tools."),
                        ),
                    ]),
                )]),
            ),
            ("required", JsonValue::Array(vec![json_str("tool")])),
        ]);
        specs.push(json_obj([
            ("name", json_str("mcp_enable_tool")),
            (
                "description",
                json_str(
                    "Enable selected MCP endpoints for this session and expose their full schemas. Pass exact names returned by mcp_list_tools. Additive and idempotent; unknown names reject the entire batch. Does not execute endpoints.",
                ),
            ),
            ("parameters_json", json_str(stringify_json(&enable_params))),
            ("default_access", json_str("exclusive")),
        ]));
    } else {
        let schema_params = json_obj([
            ("type", json_str("object")),
            (
                "properties",
                json_obj([(
                    "tools",
                    json_obj([
                        ("type", json_str("array")),
                        ("items", json_obj([("type", json_str("string"))])),
                        (
                            "description",
                            json_str("Exact MCP tool names (as returned by mcp_list_tools)."),
                        ),
                    ]),
                )]),
            ),
            ("required", JsonValue::Array(vec![json_str("tools")])),
            ("additionalProperties", JsonValue::Bool(false)),
        ]);
        specs.push(json_obj([
            ("name", json_str("mcp_tool_schema")),
            (
                "description",
                json_str(
                    "Show the full input schemas for selected MCP endpoints. Pass exact names from mcp_list_tools. Explicit calls always print the schema and count toward mcp_call_tool's once-per-visible-context budget so validation errors avoid repeating a schema already in context.",
                ),
            ),
            ("parameters_json", json_str(stringify_json(&schema_params))),
            ("default_access", json_str("read_only")),
        ]));

        let call_params = json_obj([
            ("type", json_str("object")),
            (
                "properties",
                json_obj([
                    (
                        "tool",
                        json_obj([
                            ("type", json_str("string")),
                            (
                                "description",
                                json_str("Exact MCP tool name from mcp_list_tools, or a bare tool name (optionally with 'server')."),
                            ),
                        ]),
                    ),
                    (
                        "args",
                        json_obj([
                            ("type", json_str("object")),
                            (
                                "description",
                                json_str("JSON object of arguments for the endpoint. Defaults to {}."),
                            ),
                        ]),
                    ),
                    (
                        "server",
                        json_obj([
                            (
                                "type",
                                JsonValue::Array(vec![json_str("string"), json_str("null")]),
                            ),
                            (
                                "description",
                                json_str("Optional configured server name to disambiguate a bare tool name."),
                            ),
                        ]),
                    ),
                ]),
            ),
            ("required", JsonValue::Array(vec![json_str("tool")])),
            ("additionalProperties", JsonValue::Bool(false)),
        ]);
        specs.push(json_obj([
            ("name", json_str("mcp_call_tool")),
            (
                "description",
                json_str(
                    "Invoke one MCP endpoint through a stable proxy. Pass an exact name from mcp_list_tools (or a bare tool name with optional 'server') and a JSON object of arguments. Arguments are validated against the endpoint schema before dispatch; validation errors return the diagnosis and, if not already visible in context, the expected schema.",
                ),
            ),
            ("parameters_json", json_str(stringify_json(&call_params))),
            ("default_access", json_str("exclusive")),
        ]));
    }

    write_output_json(&JsonValue::Array(specs));
    CONTROL_CONTINUE
}

fn query_tools_access(fold_env: &JsonValue) -> i32 {
    let name = fold_env
        .get("input")
        .and_then(|i| i.get("name"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    let rt = McpRuntime::load();
    if let Some(access) = coordinator_tool_access(name, &rt.effective_schema_mode) {
        write_output_json(&json_str(access));
        CONTROL_STOP
    } else {
        CONTROL_CONTINUE
    }
}

fn query_tools_active_calls() -> i32 {
    let rt = McpRuntime::load();
    let items: Vec<JsonValue> = rt
        .active_calls
        .iter()
        .filter(|c| c.owner == OWNER_COORDINATOR)
        .map(|c| JsonValue::Array(vec![json_str(&c.batch_id), json_u64(c.call_index as u64)]))
        .collect();
    write_output_json(&JsonValue::Array(items));
    CONTROL_CONTINUE
}

fn query_config_specs() -> i32 {
    let spec = json_obj([
        ("key", json_str("mcp.call_wait_ms")),
        (
            "description",
            json_str(
                "Milliseconds to wait for an MCP tool call before detaching into background (0 waits indefinitely).",
            ),
        ),
        (
            "default",
            json_obj([
                ("type", json_str("int")),
                ("v", json_u64(DEFAULT_CALL_WAIT_MS)),
            ]),
        ),
        ("allow_global", JsonValue::Bool(true)),
        (
            "schema_json",
            json_str(r#"{"type":"integer","minimum":0}"#),
        ),
    ]);
    write_output_json(&JsonValue::Array(vec![spec]));
    CONTROL_CONTINUE
}

fn query_config_validate(req: &JsonValue) -> i32 {
    let key = req.get("key").and_then(JsonValue::as_str).unwrap_or("");
    if key != "mcp.call_wait_ms" {
        write_output_json(&JsonValue::Array(Vec::new()));
        return CONTROL_CONTINUE;
    }
    let val = req.get("value");
    let valid = match val {
        None | Some(JsonValue::Null) => true,
        Some(JsonValue::Object(m)) => {
            m.get("type").and_then(JsonValue::as_str) == Some("int")
                && m.get("v").and_then(JsonValue::as_i64).is_some_and(|n| n >= 0)
        }
        _ => false,
    };
    let errs = if valid {
        Vec::new()
    } else {
        vec![json_str(
            "mcp.call_wait_ms must be a non-negative integer (0 = wait indefinitely)",
        )]
    };
    write_output_json(&JsonValue::Array(errs));
    CONTROL_CONTINUE
}

fn query_format_interrupt_channel(req: &JsonValue) -> i32 {
    let channel = req.get("channel").and_then(JsonValue::as_str).unwrap_or("");
    if channel != "mcp" {
        write_output_json(&JsonValue::Array(Vec::new()));
        return CONTROL_CONTINUE;
    }
    let items = req
        .get("items")
        .and_then(JsonValue::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut parts: Vec<JsonValue> = Vec::new();
    for item in items {
        let body = item.get("body").and_then(JsonValue::as_str).unwrap_or("");
        if !body.is_empty() {
            parts.push(json_obj([
                ("kind", json_str("text")),
                ("text", json_str(body)),
            ]));
        }
        if let Some(b64) = item
            .get("metadata")
            .and_then(|m| m.get("attachments"))
            .and_then(JsonValue::as_str)
            && let Ok(raw) = decode_base64(b64)
            && let Ok(JsonValue::Array(att_arr)) = parse_json(&raw)
        {
            for att_v in &att_arr {
                if let Some(att) = StoredAttachment::from_json(att_v) {
                    parts.push(att.to_media_part());
                }
            }
        }
    }
    let out = if parts.is_empty() {
        Vec::new()
    } else {
        vec![json_obj([("parts", JsonValue::Array(parts))])]
    };
    write_output_json(&JsonValue::Array(out));
    CONTROL_CONTINUE
}

fn query_setting_ui_meta() -> i32 {
    let rt = McpRuntime::load();
    let mut rows = Vec::new();

    // Standard L1 setting row for mcp.call_wait_ms (no current_override -> uses SetSetting).
    rows.push(json_obj([
        ("wire_key", json_str("mcp.call_wait_ms")),
        ("setting_key", json_str("mcp.call_wait_ms")),
        ("group", json_str("MCP")),
        ("label", json_str("Tool call wait timeout (ms)")),
        (
            "help",
            json_str("Milliseconds to wait before detaching an MCP call into background (0 waits indefinitely)."),
        ),
        ("kind", json_str("int")),
        ("writable", JsonValue::Bool(true)),
        ("apply", json_str("live")),
        ("choices", JsonValue::Array(Vec::new())),
        ("min", json_i64(0)),
        ("value_labels", JsonValue::Object(BTreeMap::new())),
        ("zero_label", json_str("Wait indefinitely")),
        ("persist_global", JsonValue::Bool(true)),
        ("order_hint", json_i64(10)),
    ]));

    if let Some(ref err_msg) = rt.config_error {
        rows.push(json_obj([
            ("wire_key", json_str("mcp.configuration")),
            ("setting_key", json_str("mcp.configuration")),
            ("group", json_str("MCP")),
            ("label", json_str("Configuration unavailable")),
            ("help", json_str("Repair mcp_servers.json and reload.")),
            ("kind", json_str("bool")),
            ("writable", JsonValue::Bool(false)),
            ("apply", json_str("reload")),
            ("choices", JsonValue::Array(Vec::new())),
            ("value_labels", JsonValue::Object(BTreeMap::new())),
            ("persist_global", JsonValue::Bool(false)),
            ("current_override", JsonValue::Null),
            (
                "error",
                json_obj([
                    ("code", json_str("config_error")),
                    ("message", json_str(err_msg)),
                ]),
            ),
            ("order_hint", json_i64(20)),
        ]));
        write_output_json(&JsonValue::Array(rows));
        return CONTROL_CONTINUE;
    }

    // mcp.schema_mode
    rows.push(json_obj([
        ("wire_key", json_str("mcp.schema_mode")),
        ("setting_key", json_str("mcp.schema_mode")),
        ("group", json_str("MCP")),
        ("label", json_str("Tool schema mode")),
        (
            "help",
            json_str("Proxy keeps a fixed 4-tool surface for prompt-cache stability; native exposes mcp_enable_tool to publish individual MCP schemas. Reload to apply."),
        ),
        ("kind", json_str("choice")),
        ("writable", JsonValue::Bool(true)),
        ("apply", json_str("reload")),
        (
            "choices",
            JsonValue::Array(vec![json_str("proxy"), json_str("native")]),
        ),
        (
            "value_labels",
            json_obj([
                ("proxy", json_str("Proxy (frozen tool surface)")),
                ("native", json_str("Native (mcp_enable_tool)")),
            ]),
        ),
        ("persist_global", JsonValue::Bool(false)),
        ("current_override", json_str(&rt.configured_schema_mode)),
        ("order_hint", json_i64(20)),
    ]));

    // mcp.discovery_interval_seconds
    rows.push(json_obj([
        ("wire_key", json_str("mcp.discovery_interval_seconds")),
        ("setting_key", json_str("mcp.discovery_interval_seconds")),
        ("group", json_str("MCP")),
        ("label", json_str("Discovery interval (seconds)")),
        (
            "help",
            json_str("Seconds between background catalog re-polls once an MCP tool is used (0 disables periodic re-polling; otherwise 10–3600)."),
        ),
        ("kind", json_str("int")),
        ("writable", JsonValue::Bool(true)),
        ("apply", json_str("live")),
        ("choices", JsonValue::Array(Vec::new())),
        ("min", json_i64(0)),
        ("max", json_i64(3600)),
        ("value_labels", JsonValue::Object(BTreeMap::new())),
        ("zero_label", json_str("Disabled")),
        ("persist_global", JsonValue::Bool(false)),
        ("current_override", json_u64(rt.discovery_interval_seconds)),
        ("order_hint", json_i64(21)),
    ]));

    // Per-server enabled & timeout_seconds
    for (idx, srv) in rt.servers.iter().enumerate() {
        let prefix = format!("mcp.server_{}", srv.key_hash);
        let display: String = srv.name.chars().take(100).collect();
        let base_hint = 30 + (idx as i64) * 2;

        let enabled_key = format!("{prefix}.enabled");
        rows.push(json_obj([
            ("wire_key", json_str(&enabled_key)),
            ("setting_key", json_str(&enabled_key)),
            ("group", json_str("MCP")),
            ("label", json_str(format!("{display}: Enabled"))),
            (
                "help",
                json_str("Enable or disable this MCP server. Applied live on the next MCP operation."),
            ),
            ("kind", json_str("bool")),
            ("writable", JsonValue::Bool(true)),
            ("apply", json_str("live")),
            ("choices", JsonValue::Array(Vec::new())),
            ("value_labels", JsonValue::Object(BTreeMap::new())),
            ("persist_global", JsonValue::Bool(false)),
            ("current_override", JsonValue::Bool(srv.enabled)),
            ("order_hint", json_i64(base_hint)),
        ]));

        let timeout_key = format!("{prefix}.timeout_seconds");
        rows.push(json_obj([
            ("wire_key", json_str(&timeout_key)),
            ("setting_key", json_str(&timeout_key)),
            ("group", json_str("MCP")),
            ("label", json_str(format!("{display}: Timeout (seconds)"))),
            (
                "help",
                json_str("Per-request timeout in seconds (1–600). Applied live on the next MCP operation."),
            ),
            ("kind", json_str("int")),
            ("writable", JsonValue::Bool(true)),
            ("apply", json_str("live")),
            ("choices", JsonValue::Array(Vec::new())),
            ("min", json_i64(1)),
            ("max", json_i64(600)),
            ("value_labels", JsonValue::Object(BTreeMap::new())),
            ("persist_global", JsonValue::Bool(false)),
            ("current_override", json_u64(srv.timeout_seconds)),
            ("order_hint", json_i64(base_hint + 1)),
        ]));
    }

    write_output_json(&JsonValue::Array(rows));
    CONTROL_CONTINUE
}

fn query_slash_commands_list() -> i32 {
    let spec = json_obj([
        ("name", json_str("mcp")),
        (
            "summary",
            json_str("Show MCP server status, reload config, or list discovered tools."),
        ),
        ("section", json_str("Plugins")),
        ("argument_name", json_str("subcommand")),
        ("usage", json_str("/mcp [status|reload|tools [query]]")),
        ("raw", JsonValue::Bool(false)),
        ("aliases", JsonValue::Array(Vec::new())),
        (
            "choices",
            JsonValue::Array(vec![
                json_obj([
                    ("value", json_str("status")),
                    ("display_value", json_str("status")),
                    ("description", json_str("Show MCP config and server summary")),
                ]),
                json_obj([
                    ("value", json_str("reload")),
                    ("display_value", json_str("reload")),
                    ("description", json_str("Reload mcp_servers.json")),
                ]),
                json_obj([
                    ("value", json_str("tools")),
                    ("display_value", json_str("tools")),
                    ("description", json_str("List matching tools from catalog")),
                ]),
            ]),
        ),
        ("arguments", JsonValue::Array(Vec::new())),
        ("available", JsonValue::Bool(true)),
        ("disabled_reason", json_str("")),
        (
            "surfaces",
            JsonValue::Array(vec![json_str("legacy"), json_str("textual")]),
        ),
    ]);
    write_output_json(&JsonValue::Array(vec![spec]));
    CONTROL_CONTINUE
}

// --- Coordinator Messages ---

pub fn on_message(msg_idx: i32, payload: &JsonValue) -> i32 {
    match msg_idx {
        0 => on_session_started(),
        1 => on_session_stopping(),
        2 => on_config_updated(payload),
        3 => on_catalog_updated(payload),
        4 => on_tools_start(payload),
        5 => on_tools_cancel(payload),
        6 => on_setting_write_intercept(payload),
        7 => on_slash_command_input(payload),
        _ => CONTROL_CONTINUE,
    }
}

fn on_session_started() -> i32 {
    let mut rt = McpRuntime::load();
    rt.stopping = false;
    rt.initialized = false;
    rt.active_calls.clear();
    rt.detached_ops.clear();
    rt.pending_setting_writes.clear();
    rt.pending_reload_ops.clear();
    rt.startup_sync_op_id = None;
    if !rt.config_loaded {
        match submit_json("mcp.sync_config", &json_obj([("force", JsonValue::Bool(false))])) {
            Ok(op_id) => {
                rt.startup_sync_op_id = Some(op_id.to_wire());
            }
            Err(_) => {
                // Driver unavailable — clear blocker so startup never deadlocks.
                rt.config_loaded = true;
            }
        }
    }
    rt.save();
    CONTROL_CONTINUE
}

fn on_session_stopping() -> i32 {
    let mut rt = McpRuntime::load();
    rt.stopping = true;
    let active = std::mem::take(&mut rt.active_calls);
    let detached = std::mem::take(&mut rt.detached_ops);
    let pending_writes = std::mem::take(&mut rt.pending_setting_writes);
    let pending_reloads = std::mem::take(&mut rt.pending_reload_ops);
    let startup_sync = rt.startup_sync_op_id.take();
    rt.save();

    for call in active {
        cancel_wire_op(&call.op_id);
        if let Some(ref tid) = call.timer_op_id {
            cancel_wire_op(tid);
        }
    }
    for (op_id, _) in detached {
        cancel_wire_op(&op_id);
    }
    for op_id in pending_reloads {
        cancel_wire_op(&op_id);
    }
    if let Some(op_id) = startup_sync {
        cancel_wire_op(&op_id);
    }
    for (op_id, pw) in pending_writes {
        cancel_wire_op(&op_id);
        emit_setting_intercept_done(
            &pw.request_id,
            false,
            Some(("cancelled", "session is stopping")),
        );
    }
    CONTROL_CONTINUE
}

fn on_config_updated(payload: &JsonValue) -> i32 {
    let mut rt = McpRuntime::load();
    let was_loaded = rt.config_loaded;
    rt.apply_config_snapshot(payload);
    rt.save();
    if !was_loaded && rt.config_loaded {
        maybe_emit_pacing_check();
    }
    CONTROL_CONTINUE
}

fn on_catalog_updated(payload: &JsonValue) -> i32 {
    if let Some(arr) = payload.get("tools").and_then(JsonValue::as_array) {
        let mut cat = McpCatalog::load();
        cat.update_from_wire_array(arr);
        cat.save();
    }
    CONTROL_CONTINUE
}

fn on_tools_cancel(payload: &JsonValue) -> i32 {
    let batch_id = payload
        .get("batch_id")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    let call_index = payload
        .get("call_index")
        .and_then(JsonValue::as_u64)
        .unwrap_or(usize::MAX as u64) as usize;
    let reason = payload
        .get("reason")
        .and_then(JsonValue::as_str)
        .unwrap_or("cancelled");

    let mut rt = McpRuntime::load();
    let Some(pos) = rt.active_calls.iter().position(|c| {
        c.owner == OWNER_COORDINATOR && c.batch_id == batch_id && c.call_index == call_index
    }) else {
        return CONTROL_CONTINUE;
    };
    let call = rt.active_calls.remove(pos);
    rt.save();

    cancel_wire_op(&call.op_id);
    if let Some(ref tid) = call.timer_op_id {
        cancel_wire_op(tid);
    }
    emit_tools_finished_cancelled(&call.batch_id, &call.call_id, call.call_index, reason);
    CONTROL_CONTINUE
}

fn on_tools_start(payload: &JsonValue) -> i32 {
    let name = payload.get("name").and_then(JsonValue::as_str).unwrap_or("");
    let rt = McpRuntime::load();
    if coordinator_tool_access(name, &rt.effective_schema_mode).is_none() {
        return CONTROL_CONTINUE;
    }

    let batch_id = payload
        .get("batch_id")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_string();
    let assistant_node_id = payload
        .get("assistant_node_id")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_string();
    let call_id = payload
        .get("call_id")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_string();
    let call_index = payload
        .get("call_index")
        .and_then(JsonValue::as_u64)
        .unwrap_or(0) as usize;
    let arguments_json = payload
        .get("arguments_json")
        .and_then(JsonValue::as_str)
        .unwrap_or("{}");

    emit_tools_accepted(&batch_id, call_index);

    let parsed_args = if arguments_json.trim().is_empty() {
        JsonValue::Object(BTreeMap::new())
    } else {
        match parse_json_str(arguments_json) {
            Ok(v) if matches!(v, JsonValue::Object(_)) => v,
            Ok(_) => {
                emit_tools_finished_text(
                    &batch_id,
                    &call_id,
                    call_index,
                    "ERROR: tool arguments must be a JSON object",
                    true,
                );
                return CONTROL_STOP;
            }
            Err(e) => {
                emit_tools_finished_text(
                    &batch_id,
                    &call_id,
                    call_index,
                    &format!("ERROR: invalid JSON arguments: {e}"),
                    true,
                );
                return CONTROL_STOP;
            }
        }
    };

    match name {
        "mcp_status" => {
            let st = McpState::load();
            let enabled_val = if rt.effective_schema_mode == "native" {
                JsonValue::Array(st.enabled_tools.iter().map(|s| json_str(s)).collect())
            } else {
                JsonValue::Null
            };
            start_async_call(
                "mcp.status",
                json_obj([("enabled", enabled_val)]),
                batch_id,
                assistant_node_id,
                call_id,
                call_index,
                name.to_string(),
                parsed_args,
                "exec".to_string(),
                None,
            );
        }
        "mcp_list_tools" => {
            let query = match parsed_args.get("query") {
                None | Some(JsonValue::Null) => String::new(),
                Some(JsonValue::String(s)) => s.clone(),
                _ => {
                    emit_tools_finished_text(
                        &batch_id,
                        &call_id,
                        call_index,
                        "ERROR: query and server must be strings",
                        true,
                    );
                    return CONTROL_STOP;
                }
            };
            let server = match parsed_args.get("server") {
                None | Some(JsonValue::Null) => None,
                Some(JsonValue::String(s)) => Some(s.clone()),
                _ => {
                    emit_tools_finished_text(
                        &batch_id,
                        &call_id,
                        call_index,
                        "ERROR: query and server must be strings",
                        true,
                    );
                    return CONTROL_STOP;
                }
            };
            let limit = match parsed_args.get("limit") {
                None | Some(JsonValue::Null) => 20u64,
                Some(v) => match v.as_u64() {
                    Some(n) if (1..=50).contains(&n) => n,
                    _ => {
                        emit_tools_finished_text(
                            &batch_id,
                            &call_id,
                            call_index,
                            "ERROR: limit must be an integer from 1 to 50",
                            true,
                        );
                        return CONTROL_STOP;
                    }
                },
            };
            let offset = match parsed_args.get("offset") {
                None | Some(JsonValue::Null) => 0u64,
                Some(v) => match v.as_u64() {
                    Some(n) => n,
                    None => {
                        emit_tools_finished_text(
                            &batch_id,
                            &call_id,
                            call_index,
                            "ERROR: offset must be a nonnegative integer",
                            true,
                        );
                        return CONTROL_STOP;
                    }
                },
            };
            start_async_call(
                "mcp.search",
                json_obj([
                    ("query", json_str(query)),
                    (
                        "server",
                        server.map(json_str).unwrap_or(JsonValue::Null),
                    ),
                    ("limit", json_u64(limit)),
                    ("offset", json_u64(offset)),
                ]),
                batch_id,
                assistant_node_id,
                call_id,
                call_index,
                name.to_string(),
                parsed_args,
                "exec".to_string(),
                None,
            );
        }
        "mcp_tool_schema" => {
            let Some(tools_arr) = parsed_args.get("tools").and_then(JsonValue::as_array) else {
                emit_tools_finished_text(
                    &batch_id,
                    &call_id,
                    call_index,
                    "ERROR: tools must be a non-empty list of exact endpoint names from mcp_list_tools",
                    true,
                );
                return CONTROL_STOP;
            };
            let mut cleaned = Vec::new();
            for item in tools_arr {
                let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                    emit_tools_finished_text(
                        &batch_id,
                        &call_id,
                        call_index,
                        "ERROR: tools must be a non-empty list of exact endpoint names from mcp_list_tools",
                        true,
                    );
                    return CONTROL_STOP;
                };
                cleaned.push(s.to_string());
            }
            if cleaned.is_empty() {
                emit_tools_finished_text(
                    &batch_id,
                    &call_id,
                    call_index,
                    "ERROR: tools must be a non-empty list of exact endpoint names from mcp_list_tools",
                    true,
                );
                return CONTROL_STOP;
            }
            let cat = McpCatalog::load();
            if !rt.initialized && (cat.tools.is_empty() || cleaned.iter().any(|n| !cat.tools.contains_key(n))) {
                start_async_call(
                    "mcp.init",
                    JsonValue::Object(BTreeMap::new()),
                    batch_id,
                    assistant_node_id,
                    call_id,
                    call_index,
                    name.to_string(),
                    parsed_args,
                    "init".to_string(),
                    None,
                );
            } else {
                let (text, is_err) = execute_mcp_schema(&cat, &cleaned, Some(&assistant_node_id));
                emit_tools_finished_text(&batch_id, &call_id, call_index, &text, is_err);
            }
        }
        "mcp_enable_tool" => {
            let Some(tools_arr) = parsed_args.get("tool").and_then(JsonValue::as_array) else {
                emit_tools_finished_text(
                    &batch_id,
                    &call_id,
                    call_index,
                    "ERROR: tool must be a list of exact endpoint names from mcp_list_tools",
                    true,
                );
                return CONTROL_STOP;
            };
            let mut names = Vec::new();
            for item in tools_arr {
                let Some(s) = item.as_str().filter(|s| !s.is_empty()) else {
                    emit_tools_finished_text(
                        &batch_id,
                        &call_id,
                        call_index,
                        "ERROR: tool must be a list of exact endpoint names from mcp_list_tools",
                        true,
                    );
                    return CONTROL_STOP;
                };
                names.push(s.to_string());
            }
            let cat = McpCatalog::load();
            if !rt.initialized && (cat.tools.is_empty() || names.iter().any(|n| !cat.tools.contains_key(n))) {
                start_async_call(
                    "mcp.init",
                    JsonValue::Object(BTreeMap::new()),
                    batch_id,
                    assistant_node_id,
                    call_id,
                    call_index,
                    name.to_string(),
                    parsed_args,
                    "init".to_string(),
                    None,
                );
            } else {
                let (text, is_err) = execute_enable_mcp(&cat, &names);
                emit_tools_finished_text(&batch_id, &call_id, call_index, &text, is_err);
            }
        }
        "mcp_call_tool" => {
            let tool_name = match parsed_args
                .get("tool")
                .and_then(JsonValue::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(s) => s.to_string(),
                None => {
                    emit_tools_finished_text(
                        &batch_id,
                        &call_id,
                        call_index,
                        "ERROR: tool must be a non-empty endpoint name from mcp_list_tools",
                        true,
                    );
                    return CONTROL_STOP;
                }
            };
            let server_name = match parsed_args.get("server") {
                None | Some(JsonValue::Null) => None,
                Some(JsonValue::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
                _ => {
                    emit_tools_finished_text(
                        &batch_id,
                        &call_id,
                        call_index,
                        "ERROR: server must be a non-empty configured server name or null",
                        true,
                    );
                    return CONTROL_STOP;
                }
            };
            let call_args = match parsed_args.get("args") {
                None | Some(JsonValue::Null) => JsonValue::Object(BTreeMap::new()),
                Some(v) if matches!(v, JsonValue::Object(_)) => v.clone(),
                Some(_) => {
                    emit_tools_finished_text(
                        &batch_id,
                        &call_id,
                        call_index,
                        "ERROR: args must be a JSON object",
                        true,
                    );
                    return CONTROL_STOP;
                }
            };

            if is_reserved_control_name(&tool_name) {
                emit_tools_finished_text(
                    &batch_id,
                    &call_id,
                    call_index,
                    &format!(
                        "ERROR: '{tool_name}' is a direct top-level tool, not an MCP server endpoint. Call {tool_name}(...) directly instead of passing it to mcp_call_tool."
                    ),
                    true,
                );
                return CONTROL_STOP;
            }

            let cat = McpCatalog::load();
            let resolved = resolve_invoke_target(&cat, &tool_name, server_name.as_deref());
            if !rt.initialized && (cat.tools.is_empty() || resolved.is_err()) {
                start_async_call(
                    "mcp.init",
                    JsonValue::Object(BTreeMap::new()),
                    batch_id,
                    assistant_node_id,
                    call_id,
                    call_index,
                    name.to_string(),
                    parsed_args,
                    "init".to_string(),
                    None,
                );
                return CONTROL_STOP;
            }
            match resolved {
                Err(err) => {
                    emit_tools_finished_text(&batch_id, &call_id, call_index, &err, true);
                }
                Ok(vtool) => {
                    let issues = validate_tool_args(&vtool.parameters, &call_args);
                    if !issues.is_empty() {
                        let diag = diagnose_invoke(vtool, &issues, Some(&assistant_node_id));
                        emit_tools_finished_text(&batch_id, &call_id, call_index, &diag, true);
                        return CONTROL_STOP;
                    }
                    let vname = vtool.virtual_name.clone();
                    start_async_call(
                        "mcp.call_tool",
                        json_obj([
                            ("virtual_name", json_str(&vname)),
                            ("arguments", call_args),
                        ]),
                        batch_id,
                        assistant_node_id,
                        call_id,
                        call_index,
                        name.to_string(),
                        parsed_args,
                        "exec".to_string(),
                        Some(vname),
                    );
                }
            }
        }
        _ => {}
    }

    CONTROL_STOP
}

#[allow(clippy::too_many_arguments)]
fn start_async_call(
    effect_id: &str,
    req: JsonValue,
    batch_id: String,
    assistant_node_id: String,
    call_id: String,
    call_index: usize,
    tool_name: String,
    args: JsonValue,
    phase: String,
    virtual_name: Option<String>,
) {
    let op_id = match submit_json(effect_id, &req) {
        Ok(uid) => uid.to_wire(),
        Err(rc) => {
            emit_tools_finished_text(
                &batch_id,
                &call_id,
                call_index,
                &format!("ERROR: failed to submit {effect_id} (code {rc})"),
                true,
            );
            return;
        }
    };
    let timer_op_id = maybe_start_timer();
    let mut rt = McpRuntime::load();
    rt.active_calls.push(ActiveCall {
        op_id,
        timer_op_id,
        owner: String::from(OWNER_COORDINATOR),
        batch_id,
        assistant_node_id,
        call_id,
        call_index,
        tool_name,
        args,
        phase,
        virtual_name,
    });
    rt.save();
}

fn is_schema_dump_visible(node_id: &str) -> bool {
    if node_id.is_empty() {
        return false;
    }
    let Ok(rendered) = query_json("l1.prompt.render", &JsonValue::Null) else {
        return false;
    };
    let Some(messages) = rendered.get("messages").and_then(JsonValue::as_array) else {
        return false;
    };
    messages
        .iter()
        .any(|rm| rm.get("entry_id").and_then(JsonValue::as_str) == Some(node_id))
}

fn schema_dump_shown(st: &McpState, virtual_name: &str, parameters: &JsonValue) -> bool {
    let Some(rec) = st.schema_dumps.get(virtual_name) else {
        return false;
    };
    rec.hash == schema_fingerprint(parameters) && is_schema_dump_visible(&rec.node_id)
}

fn record_schema_dump(st: &mut McpState, virtual_name: &str, parameters: &JsonValue, node_id: &str) {
    if node_id.is_empty() {
        return;
    }
    st.schema_dumps.insert(
        virtual_name.to_string(),
        SchemaDumpRec {
            node_id: node_id.to_string(),
            hash: schema_fingerprint(parameters),
        },
    );
}

fn execute_mcp_schema(
    cat: &McpCatalog,
    tools: &[String],
    record_node_id: Option<&str>,
) -> (String, bool) {
    let mut blocks = Vec::new();
    let mut missing = Vec::new();
    let mut seen = Vec::new();
    let mut st = McpState::load();
    let mut mutated = false;

    for raw in tools {
        let name = raw.trim();
        if seen.iter().any(|s| s == name) {
            continue;
        }
        seen.push(name.to_string());
        let Some(vtool) = cat.tools.get(name) else {
            missing.push(name.to_string());
            continue;
        };
        blocks.push(format!(
            "{name} ({}/{}):\n{}",
            vtool.server_name,
            vtool.tool_name,
            format_compact_schema(&vtool.parameters)
        ));
        if let Some(nid) = record_node_id {
            record_schema_dump(&mut st, name, &vtool.parameters, nid);
            mutated = true;
        }
    }
    if mutated {
        st.save();
    }
    if blocks.is_empty() {
        return (
            format!(
                "ERROR: Unknown MCP tool(s): {}. Use mcp_list_tools to discover endpoints, then pass the exact names to mcp_tool_schema.",
                missing.join(", ")
            ),
            true,
        );
    }
    if !missing.is_empty() {
        blocks.push(format!(
            "Unknown MCP tool(s): {}. Use mcp_list_tools to find exact names.",
            missing.join(", ")
        ));
    }
    (blocks.join("\n\n"), false)
}

fn diagnose_invoke(
    vtool: &crate::state::VirtualToolEntry,
    issues: &[String],
    record_node_id: Option<&str>,
) -> String {
    let mut lines = vec![format!(
        "ERROR: mcp_call_tool arguments for {}/{} do not match the tool schema:",
        vtool.server_name, vtool.tool_name
    )];
    for issue in issues {
        lines.push(format!("- {issue}"));
    }
    let mut st = McpState::load();
    if schema_dump_shown(&st, &vtool.virtual_name, &vtool.parameters) {
        lines.push(format!(
            "The schema for '{}' is already in the current context; review it above or call mcp_tool_schema to re-read it.",
            vtool.virtual_name
        ));
        return lines.join("\n");
    }
    let mut dumped = format_compact_schema(&vtool.parameters);
    if dumped.len() > MAX_DUMP_SCHEMA_CHARS {
        let truncated: String = dumped.chars().take(MAX_DUMP_SCHEMA_CHARS).collect();
        dumped = format!(
            "{}\n... [truncated; call mcp_tool_schema for the full schema]",
            truncated.trim_end()
        );
    }
    lines.push(format!("Schema for '{}':\n{dumped}", vtool.virtual_name));
    if let Some(nid) = record_node_id {
        record_schema_dump(&mut st, &vtool.virtual_name, &vtool.parameters, nid);
        st.save();
    }
    lines.join("\n")
}

fn execute_enable_mcp(cat: &McpCatalog, tools: &[String]) -> (String, bool) {
    let mut unknown: Vec<String> = tools
        .iter()
        .filter(|t| !cat.tools.contains_key(t.as_str()))
        .cloned()
        .collect();
    unknown.sort();
    unknown.dedup();
    if !unknown.is_empty() {
        return (
            format!(
                "ERROR: Unknown MCP endpoint(s): {}. Run mcp_list_tools first. Nothing enabled.",
                unknown.join(", ")
            ),
            true,
        );
    }

    // Check foreign tool collisions via l1.tools.catalog query.
    let foreign_names: Vec<String> = query_json("l1.tools.catalog", &JsonValue::Null)
        .ok()
        .and_then(|v| v.get("items").and_then(JsonValue::as_array).cloned())
        .map(|items| {
            items
                .into_iter()
                .filter_map(|spec| {
                    let n = spec.get("name")?.as_str()?.to_string();
                    let desc = spec
                        .get("description")
                        .and_then(JsonValue::as_str)
                        .unwrap_or("");
                    if desc.starts_with("[MCP:") {
                        None
                    } else {
                        Some(n)
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    for name in tools {
        if is_reserved_control_name(name) || foreign_names.iter().any(|f| f == name) {
            return (
                format!(
                    "ERROR: MCP endpoint '{name}' conflicts with another tool. Nothing enabled."
                ),
                true,
            );
        }
    }

    let mut st = McpState::load();
    let mut newly: Vec<String> = tools.to_vec();
    newly.sort();
    newly.dedup();
    st.enabled_tools.extend(newly.iter().cloned());
    st.enabled_tools.sort();
    st.enabled_tools.dedup();
    let count = st.enabled_tools.len();
    st.save();

    let out = json_obj([
        (
            "enabled",
            JsonValue::Array(newly.iter().map(|s| json_str(s)).collect()),
        ),
        ("enabled_count", json_u64(count as u64)),
    ]);
    (pretty_json(&out), false)
}

// --- Settings Intercept ---

fn emit_setting_intercept_done(
    request_id: &str,
    ok: bool,
    error: Option<(&str, &str)>,
) {
    let mut map = BTreeMap::new();
    map.insert("request_id".into(), json_str(request_id));
    map.insert("ok".into(), JsonValue::Bool(ok));
    if let Some((code, msg)) = error {
        map.insert(
            "error".into(),
            json_obj([("code", json_str(code)), ("message", json_str(msg))]),
        );
    }
    let _ = emit_json("l3.frontend.plugin_settings.intercept_done", &JsonValue::Object(map));
}

fn is_mcp_dynamic_wire_key(wire_key: &str) -> bool {
    if matches!(
        wire_key,
        "mcp.schema_mode" | "mcp.discovery_interval_seconds" | "mcp.configuration"
    ) {
        return true;
    }
    if let Some(rest) = wire_key.strip_prefix("mcp.server_")
        && let Some((hash, field)) = rest.split_once('.')
        && !hash.is_empty()
        && matches!(field, "enabled" | "timeout_seconds")
    {
        return true;
    }
    false
}

fn on_setting_write_intercept(payload: &JsonValue) -> i32 {
    let wire_key = payload
        .get("wire_key")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    if !is_mcp_dynamic_wire_key(wire_key) {
        return CONTROL_CONTINUE;
    }
    let request_id = payload
        .get("request_id")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_string();
    let value = payload.get("value").cloned().unwrap_or(JsonValue::Null);

    let _ = emit_json(
        "l3.frontend.plugin_settings.intercept_claimed",
        &json_str(&request_id),
    );

    // Local validation before hitting the driver
    match wire_key {
        "mcp.configuration" => {
            emit_setting_intercept_done(
                &request_id,
                false,
                Some(("read_only", "MCP configuration is unavailable; repair mcp_servers.json.")),
            );
            return CONTROL_STOP;
        }
        "mcp.schema_mode" => {
            let ok = value
                .as_str()
                .is_some_and(|s| s == "proxy" || s == "native");
            if !ok {
                emit_setting_intercept_done(
                    &request_id,
                    false,
                    Some(("invalid_value", "MCP schema_mode must be 'proxy' or 'native'.")),
                );
                return CONTROL_STOP;
            }
        }
        "mcp.discovery_interval_seconds" => {
            let ok = value
                .as_i64()
                .is_some_and(|n| n == 0 || (10..=3600).contains(&n));
            if !ok {
                emit_setting_intercept_done(
                    &request_id,
                    false,
                    Some((
                        "invalid_value",
                        "MCP discovery interval must be 0 (disabled) or integer seconds between 10 and 3600.",
                    )),
                );
                return CONTROL_STOP;
            }
        }
        key if key.ends_with(".enabled") => {
            if value.as_bool().is_none() {
                emit_setting_intercept_done(
                    &request_id,
                    false,
                    Some(("invalid_value", "MCP enabled must be a boolean.")),
                );
                return CONTROL_STOP;
            }
        }
        key if key.ends_with(".timeout_seconds") => {
            let ok = value.as_i64().is_some_and(|n| (1..=600).contains(&n));
            if !ok {
                emit_setting_intercept_done(
                    &request_id,
                    false,
                    Some((
                        "invalid_value",
                        "MCP timeout must be integer seconds between 1 and 600.",
                    )),
                );
                return CONTROL_STOP;
            }
        }
        _ => {}
    }

    let req = json_obj([
        ("wire_key", json_str(wire_key)),
        ("value", value),
    ]);
    match submit_json("mcp.update_config", &req) {
        Ok(op_id) => {
            let mut rt = McpRuntime::load();
            rt.pending_setting_writes.insert(
                op_id.to_wire(),
                PendingSettingWrite {
                    request_id,
                    wire_key: wire_key.to_string(),
                },
            );
            rt.save();
        }
        Err(rc) => {
            emit_setting_intercept_done(
                &request_id,
                false,
                Some(("setter_failed", &format!("failed to submit mcp.update_config (code {rc})"))),
            );
        }
    }

    CONTROL_STOP
}

// --- /mcp Slash Command ---

fn on_slash_command_input(payload: &JsonValue) -> i32 {
    let cmd = payload
        .get("command")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    if cmd != "mcp" {
        return CONTROL_CONTINUE;
    }
    let dispatch_id = payload
        .get("dispatch_id")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    let args = payload
        .get("args")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .trim();

    let _ = emit_json("l3.frontend.slash_commands.claimed", &json_str(dispatch_id));

    let mut parts = args.splitn(2, char::is_whitespace);
    let sub = parts.next().unwrap_or("").trim().to_ascii_lowercase();
    let rest = parts.next().unwrap_or("").trim();

    match sub.as_str() {
        "" | "status" => {
            let rt = McpRuntime::load();
            let cat = McpCatalog::load();
            let mut lines = Vec::new();
            let mode_note = if rt.configured_schema_mode != rt.effective_schema_mode {
                format!(
                    "{} (configured: {}; reload to apply)",
                    rt.effective_schema_mode, rt.configured_schema_mode
                )
            } else {
                rt.effective_schema_mode.clone()
            };
            lines.push(format!(
                "MCP: mode={}, discovery_interval={}s, catalog={} tool(s)",
                mode_note,
                rt.discovery_interval_seconds,
                cat.tools.len()
            ));
            if let Some(ref err) = rt.config_error {
                lines.push(format!("Config error: {}", brief(err, 200)));
            } else if rt.servers.is_empty() {
                lines.push(String::from("Servers: (none configured)"));
            } else {
                for s in &rt.servers {
                    let state = if s.enabled { "enabled" } else { "disabled" };
                    lines.push(format!(
                        "- {} [{}] ({}, timeout={}s)",
                        s.name, s.transport, state, s.timeout_seconds
                    ));
                }
            }
            let _ = emit_json("l3.frontend.set_notice", &json_str(lines.join("\n")));
        }
        "reload" => {
            match submit_json("mcp.sync_config", &json_obj([("force", JsonValue::Bool(true))])) {
                Ok(op_id) => {
                    let mut rt = McpRuntime::load();
                    rt.pending_reload_ops.push(op_id.to_wire());
                    rt.save();
                    let _ = emit_json(
                        "l3.frontend.set_notice",
                        &json_str("Reloading MCP configuration…"),
                    );
                }
                Err(rc) => {
                    let _ = emit_json(
                        "l3.frontend.set_notice",
                        &json_str(format!("MCP reload failed (code {rc})")),
                    );
                }
            }
        }
        "tools" => {
            let cat = McpCatalog::load();
            let terms: Vec<String> = rest
                .split_whitespace()
                .map(|w| w.to_ascii_lowercase())
                .collect();
            let mut matched: Vec<String> = Vec::new();
            for tool in cat.tools.values() {
                let hay = format!(
                    "{} {} {} {}",
                    tool.virtual_name, tool.server_name, tool.tool_name, tool.description
                )
                .to_ascii_lowercase();
                if terms.iter().all(|t| hay.contains(t.as_str())) {
                    matched.push(format!(
                        "- {} — {}",
                        tool.virtual_name,
                        brief(&tool.description, 100)
                    ));
                }
            }
            let msg = if matched.is_empty() {
                if cat.tools.is_empty() {
                    String::from("MCP catalog is empty (run mcp_list_tools or mcp_status to discover servers).")
                } else {
                    format!("No MCP tools matching '{rest}'.")
                }
            } else {
                let total = matched.len();
                matched.truncate(30);
                if total > 30 {
                    matched.push(format!("... and {} more", total - 30));
                }
                format!("MCP tools ({total}):\n{}", matched.join("\n"))
            };
            let _ = emit_json("l3.frontend.set_notice", &json_str(msg));
        }
        _ => {
            let _ = emit_json(
                "l3.frontend.set_notice",
                &json_str("Usage: /mcp [status|reload|tools [query]]"),
            );
        }
    }

    CONTROL_STOP
}

// --- Coordinator I/O ---

pub fn on_io(eff_idx: i32, op_id: UniqueId, frame: &JsonValue) -> i32 {
    let op_id_str = op_id.to_wire();
    match eff_idx {
        0 => {
            handle_timer_detach(&op_id_str, frame, OWNER_COORDINATOR);
            CONTROL_CONTINUE
        }
        1 => {
            on_sync_config_io(&op_id_str, frame);
            CONTROL_CONTINUE
        }
        2 => {
            on_update_config_io(&op_id_str, frame);
            CONTROL_CONTINUE
        }
        3..=6 => {
            on_mcp_tool_io(eff_idx, &op_id_str, frame);
            CONTROL_CONTINUE
        }
        _ => CONTROL_CONTINUE,
    }
}

fn on_sync_config_io(op_id_str: &str, frame: &JsonValue) {
    if frame.get("kind").and_then(JsonValue::as_str) != Some("terminal") {
        return;
    }
    let mut rt = McpRuntime::load();
    let was_loaded = rt.config_loaded;
    if rt.startup_sync_op_id.as_deref() == Some(op_id_str) {
        rt.startup_sync_op_id = None;
    }
    let is_reload = if let Some(pos) = rt.pending_reload_ops.iter().position(|id| id == op_id_str) {
        rt.pending_reload_ops.remove(pos);
        true
    } else {
        false
    };
    let outcome = frame.get("outcome");
    let status = outcome
        .and_then(|o| o.get("status"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    if status == "completed"
        && let Some(res) = outcome.and_then(|o| o.get("res"))
    {
        rt.apply_config_snapshot(res);
        maybe_update_catalog_from_field(res, "catalog");
        rt.save();
        if is_reload {
            let notice = if let Some(ref err) = rt.config_error {
                format!("MCP reload error: {}", brief(err, 200))
            } else if rt.configured_schema_mode != rt.effective_schema_mode {
                format!(
                    "MCP configuration reloaded ({} server(s), mode={}, configured={}; restart session to switch schema mode).",
                    rt.servers.len(),
                    rt.effective_schema_mode,
                    rt.configured_schema_mode
                )
            } else {
                format!(
                    "MCP configuration reloaded ({} server(s), mode={}).",
                    rt.servers.len(),
                    rt.effective_schema_mode
                )
            };
            let _ = emit_json("l3.frontend.set_notice", &json_str(notice));
        }
    } else {
        // Clear startup TurnBlockers even if the driver fails/exits so startup never deadlocks!
        rt.config_loaded = true;
        rt.save();
        if is_reload {
            let err = outcome
                .and_then(|o| o.get("error"))
                .and_then(JsonValue::as_str)
                .unwrap_or("reload failed");
            let _ = emit_json(
                "l3.frontend.set_notice",
                &json_str(format!("MCP reload failed: {err}")),
            );
        }
    }
    if !was_loaded && rt.config_loaded {
        maybe_emit_pacing_check();
    }
}

fn on_update_config_io(op_id_str: &str, frame: &JsonValue) {
    if frame.get("kind").and_then(JsonValue::as_str) != Some("terminal") {
        return;
    }
    let mut rt = McpRuntime::load();
    let Some(pw) = rt.pending_setting_writes.remove(op_id_str) else {
        return;
    };
    let outcome = frame.get("outcome");
    let status = outcome
        .and_then(|o| o.get("status"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    if status == "completed"
        && let Some(res) = outcome.and_then(|o| o.get("res"))
    {
        if let Some(cfg) = res.get("config") {
            rt.apply_config_snapshot(cfg);
        }
        maybe_update_catalog_from_field(res, "catalog");
        rt.save();

        let ok = res.get("ok").and_then(JsonValue::as_bool).unwrap_or(false);
        if ok {
            emit_setting_intercept_done(&pw.request_id, true, None);
        } else {
            let code = res
                .get("error_code")
                .and_then(JsonValue::as_str)
                .unwrap_or("setter_failed");
            let msg = res
                .get("error_message")
                .and_then(JsonValue::as_str)
                .unwrap_or("MCP configuration update failed.");
            emit_setting_intercept_done(&pw.request_id, false, Some((code, msg)));
        }
    } else {
        rt.save();
        let err = outcome
            .and_then(|o| o.get("error"))
            .and_then(JsonValue::as_str)
            .unwrap_or("MCP configuration update failed.");
        emit_setting_intercept_done(&pw.request_id, false, Some(("setter_failed", err)));
    }
}

fn on_mcp_tool_io(eff_idx: i32, op_id_str: &str, frame: &JsonValue) {
    if frame.get("kind").and_then(JsonValue::as_str) != Some("terminal") {
        return;
    }
    let outcome = frame.get("outcome");
    let status = outcome
        .and_then(|o| o.get("status"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");

    let mut rt = McpRuntime::load();
    if let Some(pos) = rt
        .active_calls
        .iter()
        .position(|c| c.owner == OWNER_COORDINATOR && c.op_id == op_id_str)
    {
        let call = rt.active_calls.remove(pos);
        if status == "completed" {
            rt.initialized = true;
        }
        rt.save();
        if let Some(ref tid) = call.timer_op_id {
            cancel_wire_op(tid);
        }
        finish_attached_call(eff_idx, call, outcome);
        return;
    }

    if let Some(detached) = rt.detached_ops.remove(op_id_str) {
        if status == "completed" {
            rt.initialized = true;
        }
        let stopping = rt.stopping;
        rt.save();
        if !stopping {
            finish_detached_call(eff_idx, detached, outcome);
        }
    }
}

fn finish_attached_call(eff_idx: i32, call: ActiveCall, outcome: Option<&JsonValue>) {
    let status = outcome
        .and_then(|o| o.get("status"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");

    match status {
        "completed" => {
            let res = outcome.and_then(|o| o.get("res"));
            let Some(res) = res else {
                emit_tools_finished_text(
                    &call.batch_id,
                    &call.call_id,
                    call.call_index,
                    "ERROR: empty driver response",
                    true,
                );
                return;
            };

            match eff_idx {
                // mcp.init
                3 => {
                    let cat = maybe_update_catalog_from_field(res, "catalog")
                        .unwrap_or_else(McpCatalog::load);
                    match call.tool_name.as_str() {
                        "mcp_tool_schema" => {
                            let names: Vec<String> = call
                                .args
                                .get("tools")
                                .and_then(JsonValue::as_array)
                                .map(|a| {
                                    a.iter()
                                        .filter_map(JsonValue::as_str)
                                        .map(String::from)
                                        .collect()
                                })
                                .unwrap_or_default();
                            let (text, is_err) =
                                execute_mcp_schema(&cat, &names, Some(&call.assistant_node_id));
                            emit_tools_finished_text(
                                &call.batch_id,
                                &call.call_id,
                                call.call_index,
                                &text,
                                is_err,
                            );
                        }
                        "mcp_enable_tool" => {
                            let names: Vec<String> = call
                                .args
                                .get("tool")
                                .and_then(JsonValue::as_array)
                                .map(|a| {
                                    a.iter()
                                        .filter_map(JsonValue::as_str)
                                        .map(String::from)
                                        .collect()
                                })
                                .unwrap_or_default();
                            let (text, is_err) = execute_enable_mcp(&cat, &names);
                            emit_tools_finished_text(
                                &call.batch_id,
                                &call.call_id,
                                call.call_index,
                                &text,
                                is_err,
                            );
                        }
                        "mcp_call_tool" => {
                            let target = call
                                .args
                                .get("tool")
                                .and_then(JsonValue::as_str)
                                .unwrap_or("")
                                .trim();
                            let server = call
                                .args
                                .get("server")
                                .and_then(JsonValue::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty());
                            let call_args = call
                                .args
                                .get("args")
                                .filter(|v| matches!(v, JsonValue::Object(_)))
                                .cloned()
                                .unwrap_or_else(|| JsonValue::Object(BTreeMap::new()));
                            match resolve_invoke_target(&cat, target, server) {
                                Err(err) => emit_tools_finished_text(
                                    &call.batch_id,
                                    &call.call_id,
                                    call.call_index,
                                    &err,
                                    true,
                                ),
                                Ok(vtool) => {
                                    let issues = validate_tool_args(&vtool.parameters, &call_args);
                                    if !issues.is_empty() {
                                        let diag = diagnose_invoke(
                                            vtool,
                                            &issues,
                                            Some(&call.assistant_node_id),
                                        );
                                        emit_tools_finished_text(
                                            &call.batch_id,
                                            &call.call_id,
                                            call.call_index,
                                            &diag,
                                            true,
                                        );
                                        return;
                                    }
                                    let vname = vtool.virtual_name.clone();
                                    start_async_call(
                                        "mcp.call_tool",
                                        json_obj([
                                            ("virtual_name", json_str(&vname)),
                                            ("arguments", call_args),
                                        ]),
                                        call.batch_id,
                                        call.assistant_node_id,
                                        call.call_id,
                                        call.call_index,
                                        call.tool_name,
                                        call.args,
                                        String::from("exec"),
                                        Some(vname),
                                    );
                                }
                            }
                        }
                        _ => {
                            emit_tools_finished_text(
                                &call.batch_id,
                                &call.call_id,
                                call.call_index,
                                &format!(
                                    "MCP initialization completed ({} tool(s) discovered).",
                                    cat.tools.len()
                                ),
                                false,
                            );
                        }
                    }
                }
                // mcp.status
                4 => {
                    maybe_update_catalog_from_field(res, "catalog");
                    let text = res.get("text").and_then(JsonValue::as_str).unwrap_or("");
                    let is_err = text.starts_with("ERROR:");
                    emit_tools_finished_text(
                        &call.batch_id,
                        &call.call_id,
                        call.call_index,
                        text,
                        is_err,
                    );
                }
                // mcp.search
                5 => {
                    maybe_update_catalog_from_field(res, "catalog");
                    let rt = McpRuntime::load();
                    let enabled = if rt.effective_schema_mode == "native" {
                        McpState::load().enabled_tools
                    } else {
                        Vec::new()
                    };
                    let text = format_search_result(res, &enabled);
                    emit_tools_finished_text(
                        &call.batch_id,
                        &call.call_id,
                        call.call_index,
                        &text,
                        false,
                    );
                }
                // mcp.call_tool
                6 => {
                    maybe_update_catalog_from_field(res, "catalog");
                    let atts = parse_call_attachments(res);
                    register_attachments(&atts);
                    let raw_text = res.get("text").and_then(JsonValue::as_str).unwrap_or("");
                    let is_error = res
                        .get("is_error")
                        .and_then(JsonValue::as_bool)
                        .unwrap_or(false)
                        || raw_text.starts_with("ERROR:")
                        || raw_text.starts_with("MCP TOOL ERROR");
                    let text = if is_error
                        && !raw_text.starts_with("ERROR:")
                        && !raw_text.starts_with("MCP TOOL ERROR")
                    {
                        format!("ERROR: {raw_text}")
                    } else {
                        raw_text.to_string()
                    };
                    let mut parts = vec![json_obj([
                        ("kind", json_str("text")),
                        ("text", json_str(text)),
                    ])];
                    for att in &atts {
                        parts.push(att.to_media_part());
                    }
                    emit_tools_finished_parts(
                        &call.batch_id,
                        &call.call_id,
                        call.call_index,
                        parts,
                        is_error,
                    );
                }
                _ => {}
            }
        }
        "failed" => {
            let err = outcome
                .and_then(|o| o.get("error"))
                .and_then(JsonValue::as_str)
                .unwrap_or("driver failed");
            emit_tools_finished_text(
                &call.batch_id,
                &call.call_id,
                call.call_index,
                &format!("ERROR: {err}"),
                true,
            );
        }
        "cancelled" => {
            emit_tools_finished_cancelled(
                &call.batch_id,
                &call.call_id,
                call.call_index,
                "cancelled",
            );
        }
        _ => {
            emit_tools_finished_text(
                &call.batch_id,
                &call.call_id,
                call.call_index,
                &format!(
                    "INTERRUPTED: MCP operation '{}' was interrupted.",
                    call.tool_name
                ),
                true,
            );
        }
    }
}

pub fn finish_detached_call(eff_idx: i32, detached: DetachedOp, outcome: Option<&JsonValue>) {
    let header = format_interrupt_header(
        &detached.tool_name,
        &detached.args,
        detached.virtual_name.as_deref(),
        &detached.invocation_id,
    );
    let status = outcome
        .and_then(|o| o.get("status"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");

    match status {
        "completed" => {
            let Some(res) = outcome.and_then(|o| o.get("res")) else {
                enqueue_mcp_interrupt(&format_mcp_interrupt(&header, "", "result"), &[]);
                return;
            };
            match eff_idx {
                // mcp.init
                3 => {
                    let cat = maybe_update_catalog_from_field(res, "catalog")
                        .unwrap_or_else(McpCatalog::load);
                    match detached.tool_name.as_str() {
                        "mcp_tool_schema" => {
                            let names: Vec<String> = detached
                                .args
                                .get("tools")
                                .and_then(JsonValue::as_array)
                                .map(|a| {
                                    a.iter()
                                        .filter_map(JsonValue::as_str)
                                        .map(String::from)
                                        .collect()
                                })
                                .unwrap_or_default();
                            let (body, _) = execute_mcp_schema(&cat, &names, None);
                            enqueue_mcp_interrupt(
                                &format_mcp_interrupt(&header, &body, "result"),
                                &[],
                            );
                        }
                        "mcp_enable_tool" => {
                            let names: Vec<String> = detached
                                .args
                                .get("tool")
                                .and_then(JsonValue::as_array)
                                .map(|a| {
                                    a.iter()
                                        .filter_map(JsonValue::as_str)
                                        .map(String::from)
                                        .collect()
                                })
                                .unwrap_or_default();
                            let (body, _) = execute_enable_mcp(&cat, &names);
                            enqueue_mcp_interrupt(
                                &format_mcp_interrupt(&header, &body, "result"),
                                &[],
                            );
                        }
                        "mcp_call_tool" => {
                            let target = detached
                                .args
                                .get("tool")
                                .and_then(JsonValue::as_str)
                                .unwrap_or("")
                                .trim();
                            let server = detached
                                .args
                                .get("server")
                                .and_then(JsonValue::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty());
                            let call_args = detached
                                .args
                                .get("args")
                                .filter(|v| matches!(v, JsonValue::Object(_)))
                                .cloned()
                                .unwrap_or_else(|| JsonValue::Object(BTreeMap::new()));
                            match resolve_invoke_target(&cat, target, server) {
                                Err(err) => {
                                    enqueue_mcp_interrupt(
                                        &format_mcp_interrupt(&header, &err, "result"),
                                        &[],
                                    );
                                }
                                Ok(vtool) => {
                                    let issues = validate_tool_args(&vtool.parameters, &call_args);
                                    if !issues.is_empty() {
                                        let body = diagnose_invoke(vtool, &issues, None);
                                        enqueue_mcp_interrupt(
                                            &format_mcp_interrupt(&header, &body, "result"),
                                            &[],
                                        );
                                        return;
                                    }
                                    let vname = vtool.virtual_name.clone();
                                    match submit_json(
                                        "mcp.call_tool",
                                        &json_obj([
                                            ("virtual_name", json_str(&vname)),
                                            ("arguments", call_args),
                                        ]),
                                    ) {
                                        Ok(follow_op) => {
                                            let mut rt = McpRuntime::load();
                                            rt.detached_ops.insert(
                                                follow_op.to_wire(),
                                                DetachedOp {
                                                    tool_name: String::from("mcp_call_tool"),
                                                    args: detached.args,
                                                    phase: String::from("exec"),
                                                    schema_mode: detached.schema_mode,
                                                    virtual_name: Some(vname),
                                                    invocation_id: detached.invocation_id,
                                                },
                                            );
                                            rt.save();
                                        }
                                        Err(rc) => {
                                            enqueue_mcp_interrupt(
                                                &format_mcp_interrupt(
                                                    &header,
                                                    &format!(
                                                        "ERROR: failed to submit mcp.call_tool (code {rc})"
                                                    ),
                                                    "error",
                                                ),
                                                &[],
                                            );
                                        }
                                    }
                                }
                            }
                        }
                        _ => {
                            let body = format!(
                                "MCP initialization completed ({} tool(s) discovered).",
                                cat.tools.len()
                            );
                            enqueue_mcp_interrupt(
                                &format_mcp_interrupt(&header, &body, "result"),
                                &[],
                            );
                        }
                    }
                }
                // mcp.status
                4 => {
                    maybe_update_catalog_from_field(res, "catalog");
                    let text = res.get("text").and_then(JsonValue::as_str).unwrap_or("");
                    enqueue_mcp_interrupt(&format_mcp_interrupt(&header, text, "result"), &[]);
                }
                // mcp.search
                5 => {
                    maybe_update_catalog_from_field(res, "catalog");
                    let enabled = if detached.schema_mode == "native" {
                        McpState::load().enabled_tools
                    } else {
                        Vec::new()
                    };
                    let body = format_search_result(res, &enabled);
                    enqueue_mcp_interrupt(&format_mcp_interrupt(&header, &body, "result"), &[]);
                }
                // mcp.call_tool
                6 => {
                    maybe_update_catalog_from_field(res, "catalog");
                    let atts = parse_call_attachments(res);
                    register_attachments(&atts);
                    let raw_text = res.get("text").and_then(JsonValue::as_str).unwrap_or("");
                    let is_error = res
                        .get("is_error")
                        .and_then(JsonValue::as_bool)
                        .unwrap_or(false);
                    let text = if is_error
                        && !raw_text.starts_with("ERROR:")
                        && !raw_text.starts_with("MCP TOOL ERROR")
                    {
                        format!("ERROR: {raw_text}")
                    } else {
                        raw_text.to_string()
                    };
                    enqueue_mcp_interrupt(&format_mcp_interrupt(&header, &text, "result"), &atts);
                }
                _ => {}
            }
        }
        "failed" => {
            let err = outcome
                .and_then(|o| o.get("error"))
                .and_then(JsonValue::as_str)
                .unwrap_or("driver failed");
            enqueue_mcp_interrupt(
                &format_mcp_interrupt(&header, &format!("ERROR: {err}"), "error"),
                &[],
            );
        }
        "cancelled" => {
            enqueue_mcp_interrupt(
                &format_mcp_interrupt(&header, "INTERRUPTED: cancelled", "interrupted"),
                &[],
            );
        }
        _ => {
            enqueue_mcp_interrupt(
                &format_mcp_interrupt(
                    &header,
                    "Background MCP operation was lost before completing.",
                    "interrupted",
                ),
                &[],
            );
        }
    }
}

#[allow(dead_code)]
fn _clean_token_ref(s: &str) -> String {
    clean_token(s)
}
