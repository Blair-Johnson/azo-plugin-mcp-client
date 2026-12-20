pub mod coordinator;
pub mod schema;
pub mod state;
pub mod virtual_router;

use azo_plugin_sdk::{
    ABI_VERSION, CONTROL_CONTINUE, JsonValue, UniqueId, json_obj, json_str, json_u64, parse_json,
    read_input, write_error, write_output_json,
};

use state::{SLICE_CATALOG, SLICE_RUNTIME, SLICE_STATE};

fn build_registration_json() -> JsonValue {
    let coordinator_comp = json_obj([
        ("id", json_str("mcp.coordinator")),
        ("tags", JsonValue::Array(vec![json_str("l1.tools")])),
        (
            "emits",
            JsonValue::Array(vec![
                json_str("l1.timer.sleep"),
                json_str("mcp.sync_config"),
                json_str("mcp.update_config"),
                json_str("mcp.init"),
                json_str("mcp.status"),
                json_str("mcp.search"),
                json_str("mcp.call_tool"),
            ]),
        ),
        (
            "on_messages",
            JsonValue::Array(vec![
                json_str("kernel.session_started"),
                json_str("kernel.session_stopping"),
                json_str("mcp.config_updated"),
                json_str("mcp.catalog_updated"),
                json_str("l1.tools.start"),
                json_str("l1.tools.cancel"),
                json_str("l3.frontend.plugin_settings.intercept"),
                json_str("l3.frontend.slash_commands.input"),
            ]),
        ),
        (
            "on_io",
            JsonValue::Array(vec![
                json_str("l1.timer.sleep"),
                json_str("mcp.sync_config"),
                json_str("mcp.update_config"),
                json_str("mcp.init"),
                json_str("mcp.status"),
                json_str("mcp.search"),
                json_str("mcp.call_tool"),
            ]),
        ),
        (
            "on_queries",
            JsonValue::Array(vec![
                json_obj([("kind", json_str("collect")), ("id", json_str("l1.tools.catalog"))]),
                json_obj([("kind", json_str("fold")), ("id", json_str("l1.tools.access"))]),
                json_obj([
                    ("kind", json_str("collect")),
                    ("id", json_str("l1.tools.active_calls")),
                ]),
                json_obj([("kind", json_str("collect")), ("id", json_str("l1.config.specs"))]),
                json_obj([
                    ("kind", json_str("collect")),
                    ("id", json_str("l1.config.validate")),
                ]),
                json_obj([
                    ("kind", json_str("collect")),
                    ("id", json_str("l1.interrupts.format_channel")),
                ]),
                json_obj([
                    ("kind", json_str("collect")),
                    ("id", json_str("l3.frontend.plugin_settings.ui_meta")),
                ]),
                json_obj([
                    ("kind", json_str("collect")),
                    ("id", json_str("l3.frontend.slash_commands.list")),
                ]),
                json_obj([
                    ("kind", json_str("collect")),
                    ("id", json_str("l1.turn.blockers")),
                ]),
            ]),
        ),
    ]);

    let virtual_router_comp = json_obj([
        ("id", json_str("mcp.virtual_router")),
        ("tags", JsonValue::Array(Vec::new())),
        (
            "emits",
            JsonValue::Array(vec![json_str("l1.timer.sleep"), json_str("mcp.call_tool")]),
        ),
        (
            "on_messages",
            JsonValue::Array(vec![json_str("l1.tools.start"), json_str("l1.tools.cancel")]),
        ),
        (
            "on_io",
            JsonValue::Array(vec![json_str("l1.timer.sleep"), json_str("mcp.call_tool")]),
        ),
        (
            "on_queries",
            JsonValue::Array(vec![
                json_obj([("kind", json_str("collect")), ("id", json_str("l1.tools.catalog"))]),
                json_obj([("kind", json_str("fold")), ("id", json_str("l1.tools.access"))]),
                json_obj([
                    ("kind", json_str("collect")),
                    ("id", json_str("l1.tools.active_calls")),
                ]),
            ]),
        ),
    ]);

    let feature = json_obj([
        ("id", json_str("mcp.client")),
        ("requires", JsonValue::Array(Vec::new())),
        ("unique_tags", JsonValue::Array(Vec::new())),
        (
            "slices",
            JsonValue::Array(vec![
                json_obj([
                    ("id", json_str(SLICE_STATE)),
                    ("durable", JsonValue::Bool(true)),
                    ("schema_version", json_u64(1)),
                    ("on_fork", json_str("clone")),
                ]),
                json_obj([
                    ("id", json_str(SLICE_RUNTIME)),
                    ("durable", JsonValue::Bool(false)),
                    ("schema_version", json_u64(1)),
                    ("on_fork", json_str("reset")),
                ]),
                json_obj([
                    ("id", json_str(SLICE_CATALOG)),
                    ("durable", JsonValue::Bool(false)),
                    ("schema_version", json_u64(1)),
                    ("on_fork", json_str("reset")),
                ]),
            ]),
        ),
        (
            "ordering",
            JsonValue::Array(vec![json_obj([
                ("before_kind", json_str("tag")),
                ("before_id", json_str("l1.tools")),
                ("after_kind", json_str("component")),
                ("after_id", json_str("mcp.virtual_router")),
                ("optional", JsonValue::Bool(true)),
            ])]),
        ),
        (
            "components",
            JsonValue::Array(vec![coordinator_comp, virtual_router_comp]),
        ),
    ]);

    json_obj([
        ("features", JsonValue::Array(vec![feature])),
        (
            "custom_messages",
            JsonValue::Array(vec![
                json_obj([
                    ("id", json_str("mcp.config_updated")),
                    ("dispatch", json_str("broadcast")),
                ]),
                json_obj([
                    ("id", json_str("mcp.catalog_updated")),
                    ("dispatch", json_str("broadcast")),
                ]),
            ]),
        ),
        ("custom_queries", JsonValue::Array(Vec::new())),
        (
            "custom_effects",
            JsonValue::Array(vec![
                json_obj([
                    ("id", json_str("mcp.sync_config")),
                    ("survivable", JsonValue::Bool(false)),
                ]),
                json_obj([
                    ("id", json_str("mcp.update_config")),
                    ("survivable", JsonValue::Bool(false)),
                ]),
                json_obj([
                    ("id", json_str("mcp.init")),
                    ("survivable", JsonValue::Bool(false)),
                ]),
                json_obj([
                    ("id", json_str("mcp.status")),
                    ("survivable", JsonValue::Bool(false)),
                ]),
                json_obj([
                    ("id", json_str("mcp.search")),
                    ("survivable", JsonValue::Bool(false)),
                ]),
                json_obj([
                    ("id", json_str("mcp.call_tool")),
                    ("survivable", JsonValue::Bool(false)),
                ]),
            ]),
        ),
    ])
}

#[unsafe(no_mangle)]
pub extern "C" fn azo_abi_version() -> i32 {
    ABI_VERSION
}

#[unsafe(no_mangle)]
pub extern "C" fn azo_register(input_len: i32) -> i32 {
    let _ = read_input(input_len);
    let reg = build_registration_json();
    let rc = write_output_json(&reg);
    if rc < 0 { rc } else { 0 }
}

#[unsafe(no_mangle)]
pub extern "C" fn azo_on_message(comp_idx: i32, msg_idx: i32, input_len: i32) -> i32 {
    let raw = read_input(input_len);
    let payload = if raw.is_empty() {
        JsonValue::Null
    } else {
        match parse_json(&raw) {
            Ok(v) => v,
            Err(e) => return write_error(&format!("invalid message json: {e}")),
        }
    };
    match comp_idx {
        0 => coordinator::on_message(msg_idx, &payload),
        1 => virtual_router::on_message(msg_idx, &payload),
        _ => CONTROL_CONTINUE,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn azo_on_io(
    comp_idx: i32,
    eff_idx: i32,
    op_gen: i64,
    op_seq: i64,
    input_len: i32,
) -> i32 {
    let raw = read_input(input_len);
    let frame = match parse_json(&raw) {
        Ok(v) => v,
        Err(e) => return write_error(&format!("invalid io frame json: {e}")),
    };
    let op_id = UniqueId {
        generation: op_gen as u64,
        seq: op_seq as u64,
    };
    match comp_idx {
        0 => coordinator::on_io(eff_idx, op_id, &frame),
        1 => virtual_router::on_io(eff_idx, op_id, &frame),
        _ => CONTROL_CONTINUE,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn azo_on_query(comp_idx: i32, query_idx: i32, input_len: i32) -> i32 {
    let raw = read_input(input_len);
    let input = if raw.is_empty() {
        JsonValue::Null
    } else {
        match parse_json(&raw) {
            Ok(v) => v,
            Err(e) => return write_error(&format!("invalid query input json: {e}")),
        }
    };
    match comp_idx {
        0 => coordinator::on_query(query_idx, &input),
        1 => virtual_router::on_query(query_idx, &input),
        _ => CONTROL_CONTINUE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use azo_plugin_sdk::parse_json_str;

    #[test]
    fn registration_json_has_expected_structure() {
        let reg = build_registration_json();
        let features = reg.get("features").unwrap().as_array().unwrap();
        assert_eq!(features.len(), 1);
        let comps = features[0].get("components").unwrap().as_array().unwrap();
        assert_eq!(comps.len(), 2);
        assert_eq!(comps[0].get("id").unwrap().as_str(), Some("mcp.coordinator"));
        assert_eq!(comps[1].get("id").unwrap().as_str(), Some("mcp.virtual_router"));
        let effects = reg.get("custom_effects").unwrap().as_array().unwrap();
        assert_eq!(effects.len(), 6);
        let msgs = reg.get("custom_messages").unwrap().as_array().unwrap();
        assert_eq!(msgs.len(), 2);
    }

    #[test]
    fn schema_validator_covers_core_keywords() {
        let schema = parse_json_str(
            r#"{
                "type": "object",
                "required": ["path", "mode"],
                "additionalProperties": false,
                "properties": {
                    "path": { "type": "string", "minLength": 2, "maxLength": 10 },
                    "mode": { "enum": ["read", "write"] },
                    "count": { "type": "integer", "minimum": 1, "maximum": 5 },
                    "tag": { "const": "v1" },
                    "items": { "type": "array", "items": { "type": "string" } },
                    "choice": { "anyOf": [{"type": "integer"}, {"type": "boolean"}] },
                    "exact": { "oneOf": [{"type": "number", "minimum": 0}, {"type": "string"}] },
                    "combo": { "allOf": [{"type": "number", "minimum": 2}, {"type": "number", "maximum": 4}] }
                }
            }"#,
        )
        .unwrap();

        let ok_args = parse_json_str(
            r#"{"path":"abc","mode":"read","count":3,"tag":"v1","items":["a","b"],"choice":true,"exact":1,"combo":3}"#,
        )
        .unwrap();
        assert!(schema::validate_tool_args(&schema, &ok_args).is_empty());

        let bad_args = parse_json_str(
            r#"{"path":"x","mode":"delete","count":9,"tag":"v2","extra":1,"items":[123],"choice":"str","combo":10}"#,
        )
        .unwrap();
        let issues = schema::validate_tool_args(&schema, &bad_args);
        assert!(issues.iter().any(|i| i.contains("minLength")));
        assert!(issues.iter().any(|i| i.contains("not one of")));
        assert!(issues.iter().any(|i| i.contains("maximum")));
        assert!(issues.iter().any(|i| i.contains("const")));
        assert!(issues.iter().any(|i| i.contains("Additional properties")));
        assert!(issues.iter().any(|i| i.contains("items/0")));
        assert!(issues.iter().any(|i| i.contains("any of")));
    }

    #[test]
    fn sha256_known_vector_and_fingerprint() {
        assert_eq!(
            schema::sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            schema::sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let p = parse_json_str(r#"{"type":"object","properties":{}}"#).unwrap();
        assert_eq!(schema::schema_fingerprint(&p).len(), 12);
    }

    #[test]
    fn resolve_target_exact_bare_and_ambiguous() {
        let mut cat = state::McpCatalog::default();
        cat.tools.insert(
            "mcp_alpha_echo".into(),
            state::VirtualToolEntry {
                virtual_name: "mcp_alpha_echo".into(),
                server_name: "alpha".into(),
                tool_name: "echo".into(),
                description: "echo".into(),
                parameters: schema::default_empty_object(),
            },
        );
        cat.tools.insert(
            "mcp_beta_echo".into(),
            state::VirtualToolEntry {
                virtual_name: "mcp_beta_echo".into(),
                server_name: "beta".into(),
                tool_name: "echo".into(),
                description: "echo".into(),
                parameters: schema::default_empty_object(),
            },
        );
        assert!(schema::resolve_invoke_target(&cat, "mcp_alpha_echo", None).is_ok());
        assert!(schema::resolve_invoke_target(&cat, "echo", None).is_err());
        assert_eq!(
            schema::resolve_invoke_target(&cat, "echo", Some("beta"))
                .unwrap()
                .virtual_name,
            "mcp_beta_echo"
        );
        assert!(schema::resolve_invoke_target(&cat, "mcp_status", None).is_err());
    }

    #[test]
    fn state_slices_roundtrip() {
        let mut st = state::McpState::default();
        st.enabled_tools = vec!["mcp_demo_a".into(), "mcp_demo_b".into()];
        st.schema_dumps.insert(
            "mcp_demo_a".into(),
            state::SchemaDumpRec {
                node_id: "1:42".into(),
                hash: "0123456789ab".into(),
            },
        );
        let round = state::McpState::from_json(&st.to_json());
        assert_eq!(st, round);
    }

    #[test]
    fn schema_validator_resolves_local_refs_and_fails_open_on_unsupported_oneof_and_not() {
        // 1. Pydantic/Zod-style $defs + $ref + oneOf with pattern-distinguished string branches.
        let pydantic_schema = parse_json_str(
            r##"{
                "type": "object",
                "$defs": {
                    "Email": { "type": "string", "pattern": "^[^@]+@[^@]+$" },
                    "Phone": { "type": "string", "pattern": "^\\+[0-9]+$" },
                    "User": {
                        "type": "object",
                        "required": ["name"],
                        "properties": {
                            "name": { "type": "string", "minLength": 2 }
                        }
                    }
                },
                "required": ["contact", "user"],
                "properties": {
                    "contact": {
                        "oneOf": [
                            { "$ref": "#/$defs/Email" },
                            { "$ref": "#/$defs/Phone" }
                        ]
                    },
                    "user": { "$ref": "#/$defs/User" },
                    "excluded": {
                        "not": { "type": "string", "pattern": "^admin" }
                    }
                }
            }"##,
        )
        .unwrap();

        // Valid call: both oneOf branches use `pattern`, so oneOf fails open instead of falsely
        // rejecting with "matched 2 schemas in oneOf"; `not` with `pattern` also fails open;
        // `$ref` to `#/$defs/User` is still strictly validated!
        let valid_args = parse_json_str(
            r#"{"contact": "alice@example.com", "user": {"name": "Alice"}, "excluded": "guest"}"#,
        )
        .unwrap();
        assert!(
            schema::validate_tool_args(&pydantic_schema, &valid_args).is_empty(),
            "Pydantic/Zod oneOf + $ref + pattern must not falsely reject valid args"
        );

        // Invalid nested `$ref` target (`User.name` too short) MUST still be rejected!
        let bad_ref_args = parse_json_str(
            r#"{"contact": "alice@example.com", "user": {"name": "A"}}"#,
        )
        .unwrap();
        let issues = schema::validate_tool_args(&pydantic_schema, &bad_ref_args);
        assert!(
            issues.iter().any(|i| i.contains("minLength")),
            "expected local $ref validation error, got {issues:?}"
        );

        // 2. Cyclic `$ref` terminates safely without stack overflow.
        let cyclic_schema = parse_json_str(
            r##"{
                "type": "object",
                "definitions": {
                    "Node": {
                        "type": "object",
                        "properties": {
                            "value": { "type": "integer" },
                            "next": { "$ref": "#/definitions/Node" }
                        }
                    }
                },
                "properties": {
                    "root": { "$ref": "#/definitions/Node" }
                }
            }"##,
        )
        .unwrap();
        let cyclic_ok =
            parse_json_str(r#"{"root": {"value": 1, "next": {"value": 2}}}"#).unwrap();
        assert!(schema::validate_tool_args(&cyclic_schema, &cyclic_ok).is_empty());

        // 3. `oneOf` with external unresolved `$ref` fails open cleanly.
        let ext_ref_schema = parse_json_str(
            r#"{
                "type": "object",
                "properties": {
                    "x": {
                        "oneOf": [
                            { "$ref": "https://example.com/schemas/a.json" },
                            { "type": "string" }
                        ]
                    }
                }
            }"#,
        )
        .unwrap();
        let ext_ok = parse_json_str(r#"{"x": "hello"}"#).unwrap();
        assert!(schema::validate_tool_args(&ext_ref_schema, &ext_ok).is_empty());

        // 4. `not` with only supported keywords is still strictly enforced.
        let strict_not = parse_json_str(
            r#"{
                "type": "object",
                "properties": {
                    "x": { "not": { "type": "integer" } }
                }
            }"#,
        )
        .unwrap();
        assert!(!schema::validate_tool_args(&strict_not, &parse_json_str(r#"{"x": 42}"#).unwrap()).is_empty());
        assert!(schema::validate_tool_args(&strict_not, &parse_json_str(r#"{"x": "ok"}"#).unwrap()).is_empty());
    }

    #[test]
    fn runtime_latches_effective_schema_mode_and_gates_tools_and_turn_blockers() {
        let mut rt = state::McpRuntime::default();
        // Before first config_updated -> TurnBlockers blocks!
        assert!(!rt.config_loaded);
        assert_eq!(
            coordinator::turn_blockers_for_runtime(&rt)
                .as_array()
                .unwrap()
                .len(),
            1
        );

        // First config snapshot latches effective_schema_mode = "native" and clears TurnBlockers.
        let snap1 = parse_json_str(
            r#"{"schema_mode":"native","discovery_interval_seconds":120,"servers":[]}"#,
        )
        .unwrap();
        rt.apply_config_snapshot(&snap1);
        assert!(rt.config_loaded);
        assert_eq!(rt.effective_schema_mode, "native");
        assert_eq!(rt.configured_schema_mode, "native");
        assert!(rt.schema_mode_latched);
        assert!(
            coordinator::turn_blockers_for_runtime(&rt)
                .as_array()
                .unwrap()
                .is_empty()
        );

        // Subsequent config change to "proxy" updates configured_schema_mode for /config UI,
        // while keeping effective_schema_mode latched to "native" until reload!
        let snap2 = parse_json_str(
            r#"{"schema_mode":"proxy","discovery_interval_seconds":60,"servers":[]}"#,
        )
        .unwrap();
        rt.apply_config_snapshot(&snap2);
        assert_eq!(rt.configured_schema_mode, "proxy");
        assert_eq!(rt.effective_schema_mode, "native");

        // Tool gating checks:
        assert_eq!(coordinator::coordinator_tool_access("mcp_status", "proxy"), Some("read_only"));
        assert_eq!(coordinator::coordinator_tool_access("mcp_tool_schema", "proxy"), Some("read_only"));
        assert_eq!(coordinator::coordinator_tool_access("mcp_call_tool", "proxy"), Some("exclusive"));
        assert_eq!(coordinator::coordinator_tool_access("mcp_enable_tool", "proxy"), None);

        assert_eq!(coordinator::coordinator_tool_access("mcp_status", "native"), Some("read_only"));
        assert_eq!(coordinator::coordinator_tool_access("mcp_enable_tool", "native"), Some("exclusive"));
        assert_eq!(coordinator::coordinator_tool_access("mcp_tool_schema", "native"), None);
        assert_eq!(coordinator::coordinator_tool_access("mcp_call_tool", "native"), None);

        // Runtime JSON round-trip preserves latched fields.
        let rt_round = state::McpRuntime::from_json(&rt.to_json());
        assert_eq!(rt, rt_round);
    }

    #[test]
    fn compact_schema_strips_boilerplate_and_cuts_size_without_info_loss() {
        let raw = parse_json_str(
            r#"{
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "additionalProperties": false,
                "required": ["query"],
                "properties": {
                    "query": {
                        "title": "Query",
                        "type": "string",
                        "description": "Search query text"
                    },
                    "limit": {
                        "title": "Limit",
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 100,
                        "default": 20,
                        "description": "Max items"
                    },
                    "tags": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Filter tags"
                    },
                    "options": {
                        "type": "object",
                        "additionalProperties": false,
                        "required": [],
                        "properties": {
                            "strict": { "type": "boolean" }
                        }
                    }
                }
            }"#,
        )
        .unwrap();

        let pretty = schema::pretty_json(&raw);
        let compact = schema::format_compact_schema(&raw);

        // Concise 2-line format (params summary + 1-line JSON schema)
        let lines: Vec<&str> = compact.lines().collect();
        assert_eq!(lines.len(), 2, "expected 2 lines, got:\n{compact}");
        assert_eq!(
            lines[0],
            "params: query* (string), limit (integer), options (object), tags (string[])"
        );
        assert!(lines[1].starts_with("schema: {"), "{compact}");

        // Boilerplate stripped, substantive constraints preserved
        assert!(!compact.contains("$schema"), "{compact}");
        assert!(!compact.contains(r#""title":"Query""#), "{compact}");
        assert!(!compact.contains(r#""title":"Limit""#), "{compact}");
        assert!(!compact.contains(r#""required":[]"#), "{compact}");
        // Nested additionalProperties:false preserved while top-level stripped
        assert_eq!(
            compact.matches(r#""additionalProperties":false"#).count(),
            1,
            "{compact}"
        );
        assert!(compact.contains(r#""minimum":1"#), "{compact}");
        assert!(compact.contains(r#""maximum":100"#), "{compact}");
        assert!(compact.contains(r#""default":20"#), "{compact}");
        assert!(compact.contains("Search query text"), "{compact}");

        // Significant size reduction vs pretty_json
        assert!(
            compact.len() * 100 < pretty.len() * 65,
            "expected compact ({}) to be well under 65% of pretty ({})",
            compact.len(),
            pretty.len()
        );

        // Empty-args schema
        let empty = parse_json_str(
            r#"{"$schema":"http://json-schema.org/draft-07/schema#","type":"object","properties":{},"required":[],"additionalProperties":false}"#,
        )
        .unwrap();
        assert_eq!(
            schema::format_compact_schema(&empty),
            "params: (none)\nschema: {\"type\":\"object\"}"
        );
    }
}
