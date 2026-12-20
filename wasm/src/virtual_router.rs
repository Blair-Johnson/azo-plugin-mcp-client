use std::collections::BTreeMap;

use azo_plugin_sdk::{
    CONTROL_CONTINUE, CONTROL_STOP, JsonValue, UniqueId, json_obj, json_str, json_u64,
    parse_json_str, stringify_json, submit_json, write_output_json,
};

use crate::coordinator::{
    cancel_wire_op, emit_tools_accepted, emit_tools_finished_cancelled, emit_tools_finished_parts,
    emit_tools_finished_text, finish_detached_call, handle_timer_detach, maybe_start_timer,
    maybe_update_catalog_from_field, parse_call_attachments, register_attachments,
};
use crate::state::{ActiveCall, McpCatalog, McpRuntime, McpState, is_reserved_control_name};

pub const OWNER_VIRTUAL_ROUTER: &str = "virtual_router";

pub fn on_query(query_idx: i32, input: &JsonValue) -> i32 {
    match query_idx {
        0 => query_tools_catalog(),
        1 => query_tools_access(input),
        2 => query_tools_active_calls(),
        _ => CONTROL_CONTINUE,
    }
}

fn query_tools_catalog() -> i32 {
    let rt = McpRuntime::load();
    if rt.effective_schema_mode != "native" {
        write_output_json(&JsonValue::Array(Vec::new()));
        return CONTROL_CONTINUE;
    }
    let st = McpState::load();
    let cat = McpCatalog::load();
    let mut specs = Vec::new();
    for name in &st.enabled_tools {
        if is_reserved_control_name(name) {
            continue;
        }
        let Some(vtool) = cat.tools.get(name) else {
            continue;
        };
        specs.push(json_obj([
            ("name", json_str(&vtool.virtual_name)),
            (
                "description",
                json_str(format!(
                    "[MCP:{}/{}] {}",
                    vtool.server_name, vtool.tool_name, vtool.description
                )),
            ),
            (
                "parameters_json",
                json_str(stringify_json(&vtool.parameters)),
            ),
            ("default_access", json_str("exclusive")),
        ]));
    }
    write_output_json(&JsonValue::Array(specs));
    CONTROL_CONTINUE
}

fn query_tools_access(fold_env: &JsonValue) -> i32 {
    // Only claim if no earlier handler already set access.
    if !matches!(fold_env.get("acc"), None | Some(JsonValue::Null)) {
        return CONTROL_CONTINUE;
    }
    let rt = McpRuntime::load();
    if rt.effective_schema_mode != "native" {
        return CONTROL_CONTINUE;
    }
    let name = fold_env
        .get("input")
        .and_then(|i| i.get("name"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    if is_reserved_control_name(name) {
        return CONTROL_CONTINUE;
    }
    let st = McpState::load();
    let cat = McpCatalog::load();
    if st.enabled_tools.iter().any(|e| e == name) && cat.tools.contains_key(name) {
        write_output_json(&json_str("exclusive"));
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
        .filter(|c| c.owner == OWNER_VIRTUAL_ROUTER)
        .map(|c| JsonValue::Array(vec![json_str(&c.batch_id), json_u64(c.call_index as u64)]))
        .collect();
    write_output_json(&JsonValue::Array(items));
    CONTROL_CONTINUE
}

pub fn on_message(msg_idx: i32, payload: &JsonValue) -> i32 {
    match msg_idx {
        0 => on_tools_start(payload),
        1 => on_tools_cancel(payload),
        _ => CONTROL_CONTINUE,
    }
}

fn on_tools_start(payload: &JsonValue) -> i32 {
    let rt = McpRuntime::load();
    if rt.effective_schema_mode != "native" {
        return CONTROL_CONTINUE;
    }
    let name = payload.get("name").and_then(JsonValue::as_str).unwrap_or("");
    if is_reserved_control_name(name) {
        return CONTROL_CONTINUE;
    }
    let cat = McpCatalog::load();
    if !cat.tools.contains_key(name) {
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

    let st = McpState::load();
    if !st.enabled_tools.iter().any(|e| e == name) {
        emit_tools_finished_text(
            &batch_id,
            &call_id,
            call_index,
            &format!(
                "ERROR: MCP endpoint '{name}' is disabled. Use mcp_enable_tool(tool=['{name}']) first."
            ),
            true,
        );
        return CONTROL_STOP;
    }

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

    let req = json_obj([
        ("virtual_name", json_str(name)),
        ("arguments", parsed_args.clone()),
    ]);
    let op_id = match submit_json("mcp.call_tool", &req) {
        Ok(uid) => uid.to_wire(),
        Err(rc) => {
            emit_tools_finished_text(
                &batch_id,
                &call_id,
                call_index,
                &format!("ERROR: failed to submit mcp.call_tool (code {rc})"),
                true,
            );
            return CONTROL_STOP;
        }
    };
    let timer_op_id = maybe_start_timer();
    let mut rt_mut = McpRuntime::load();
    rt_mut.active_calls.push(ActiveCall {
        op_id,
        timer_op_id,
        owner: String::from(OWNER_VIRTUAL_ROUTER),
        batch_id,
        assistant_node_id,
        call_id,
        call_index,
        tool_name: name.to_string(),
        args: parsed_args,
        phase: String::from("exec"),
        virtual_name: Some(name.to_string()),
    });
    rt_mut.save();
    CONTROL_STOP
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
        c.owner == OWNER_VIRTUAL_ROUTER && c.batch_id == batch_id && c.call_index == call_index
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

pub fn on_io(eff_idx: i32, op_id: UniqueId, frame: &JsonValue) -> i32 {
    let op_id_str = op_id.to_wire();
    match eff_idx {
        0 => {
            handle_timer_detach(&op_id_str, frame, OWNER_VIRTUAL_ROUTER);
            CONTROL_CONTINUE
        }
        1 => {
            on_call_tool_io(&op_id_str, frame);
            CONTROL_CONTINUE
        }
        _ => CONTROL_CONTINUE,
    }
}

fn on_call_tool_io(op_id_str: &str, frame: &JsonValue) {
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
        .position(|c| c.owner == OWNER_VIRTUAL_ROUTER && c.op_id == op_id_str)
    {
        let call = rt.active_calls.remove(pos);
        if status == "completed" {
            rt.initialized = true;
        }
        rt.save();
        if let Some(ref tid) = call.timer_op_id {
            cancel_wire_op(tid);
        }
        match status {
            "completed" => {
                if let Some(res) = outcome.and_then(|o| o.get("res")) {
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
                } else {
                    emit_tools_finished_text(
                        &call.batch_id,
                        &call.call_id,
                        call.call_index,
                        "ERROR: empty driver response",
                        true,
                    );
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
                        "INTERRUPTED: MCP tool '{}' was interrupted.",
                        call.tool_name
                    ),
                    true,
                );
            }
        }
        return;
    }

    if let Some(detached) = rt.detached_ops.remove(op_id_str) {
        if status == "completed" {
            rt.initialized = true;
        }
        let stopping = rt.stopping;
        rt.save();
        if !stopping {
            // eff_idx 6 == mcp.call_tool in finish_detached_call
            finish_detached_call(6, detached, outcome);
        }
    }
}
