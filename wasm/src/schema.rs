use std::collections::BTreeMap;

use azo_plugin_sdk::{JsonValue, json::write_json_str, stringify_json};

use crate::state::{McpCatalog, VirtualToolEntry, is_reserved_control_name};

pub const MAX_VALIDATION_SCHEMA_CHARS: usize = 200_000;
pub const MAX_DUMP_SCHEMA_CHARS: usize = 20_000;
const MAX_SCHEMA_DEPTH: usize = 32;
const MAX_ISSUES: usize = 8;

/// Clean token normalization matching the reference Python `_clean_token`.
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

pub fn brief(text: &str, limit: usize) -> String {
    let collapsed: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let count = collapsed.chars().count();
    if count <= limit {
        return collapsed;
    }
    let keep = limit.saturating_sub(1);
    let prefix: String = collapsed.chars().take(keep).collect();
    format!("{}…", prefix.trim_end())
}

pub fn pretty_json(v: &JsonValue) -> String {
    let mut out = String::new();
    write_pretty(v, 0, &mut out);
    out
}

fn write_pretty(v: &JsonValue, indent: usize, out: &mut String) {
    match v {
        JsonValue::Null => out.push_str("null"),
        JsonValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        JsonValue::Number(n) => out.push_str(n),
        JsonValue::String(s) => write_json_str(s, out),
        JsonValue::Array(arr) => {
            if arr.is_empty() {
                out.push_str("[]");
                return;
            }
            out.push_str("[\n");
            for (i, item) in arr.iter().enumerate() {
                if i > 0 {
                    out.push_str(",\n");
                }
                for _ in 0..(indent + 2) {
                    out.push(' ');
                }
                write_pretty(item, indent + 2, out);
            }
            out.push('\n');
            for _ in 0..indent {
                out.push(' ');
            }
            out.push(']');
        }
        JsonValue::Object(map) => {
            if map.is_empty() {
                out.push_str("{}");
                return;
            }
            out.push_str("{\n");
            for (i, (k, val)) in map.iter().enumerate() {
                if i > 0 {
                    out.push_str(",\n");
                }
                for _ in 0..(indent + 2) {
                    out.push(' ');
                }
                write_json_str(k, out);
                out.push_str(": ");
                write_pretty(val, indent + 2, out);
            }
            out.push('\n');
            for _ in 0..indent {
                out.push(' ');
            }
            out.push('}');
        }
    }
}

/// Pure-Rust SHA-256 (FIPS 180-4) with zero external crate dependencies.
pub fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(((data.len() + 9 + 63) / 64) * 64);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[4 * i],
                chunk[4 * i + 1],
                chunk[4 * i + 2],
                chunk[4 * i + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub fn sha256_hex(data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = sha256_bytes(data);
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0xf) as usize] as char);
    }
    out
}

pub fn schema_fingerprint(parameters: &JsonValue) -> String {
    let raw = stringify_json(parameters);
    sha256_hex(raw.as_bytes())[..12].to_string()
}

const UNSUPPORTED_VALIDATION_KEYWORDS: &[&str] = &[
    "pattern",
    "format",
    "multipleOf",
    "minProperties",
    "maxProperties",
    "uniqueItems",
    "patternProperties",
    "dependencies",
    "dependentRequired",
    "dependentSchemas",
    "if",
    "then",
    "else",
    "propertyNames",
    "contains",
    "unevaluatedProperties",
    "unevaluatedItems",
    "prefixItems",
];

fn percent_decode_segment(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(h), Some(l)) = (hi, lo) {
                out.push(((h << 4) | l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn unescape_json_pointer_segment(raw: &str) -> String {
    let pct = percent_decode_segment(raw);
    pct.replace("~1", "/").replace("~0", "~")
}

/// Resolves a local JSON Pointer `$ref` (`#` or `#/$defs/...` or `#/definitions/...`).
/// Returns `None` for external references, anchors, or missing targets.
fn resolve_local_ref<'a>(root: &'a JsonValue, ref_str: &str) -> Option<&'a JsonValue> {
    if ref_str == "#" {
        return Some(root);
    }
    let rest = ref_str.strip_prefix("#/")?;
    let mut cur = root;
    for raw_seg in rest.split('/') {
        let seg = unescape_json_pointer_segment(raw_seg);
        match cur {
            JsonValue::Object(map) => {
                cur = map.get(&seg)?;
            }
            JsonValue::Array(arr) => {
                let idx = seg.parse::<usize>().ok()?;
                cur = arr.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(cur)
}

/// Returns `true` if `schema` (or any transitively referenced subschema) uses a JSON Schema
/// validation keyword that this lightweight validator does not enforce (or an unresolved/external
/// `$ref`). Used so `oneOf` / `not` fail open instead of falsely rejecting valid tool calls.
fn subschema_has_unsupported_keywords(
    root: &JsonValue,
    schema: &JsonValue,
    depth: usize,
    visited_refs: &mut Vec<String>,
) -> bool {
    if depth > MAX_SCHEMA_DEPTH {
        return true;
    }
    let Some(spec) = schema.as_object() else {
        return false;
    };
    for &kw in UNSUPPORTED_VALIDATION_KEYWORDS {
        if spec.contains_key(kw) {
            return true;
        }
    }
    if let Some(ref_val) = spec.get("$ref") {
        let Some(ref_str) = ref_val.as_str() else {
            return true;
        };
        let Some(target) = resolve_local_ref(root, ref_str) else {
            return true;
        };
        if !visited_refs.iter().any(|r| r == ref_str) {
            visited_refs.push(ref_str.to_string());
            let has = subschema_has_unsupported_keywords(root, target, depth + 1, visited_refs);
            visited_refs.pop();
            if has {
                return true;
            }
        }
    }
    if let Some(JsonValue::Object(props)) = spec.get("properties") {
        for prop_schema in props.values() {
            if subschema_has_unsupported_keywords(root, prop_schema, depth + 1, visited_refs) {
                return true;
            }
        }
    }
    if let Some(addl) = spec.get("additionalProperties")
        && matches!(addl, JsonValue::Object(_))
        && subschema_has_unsupported_keywords(root, addl, depth + 1, visited_refs)
    {
        return true;
    }
    if let Some(items) = spec.get("items") {
        match items {
            JsonValue::Array(arr) => {
                for sub in arr {
                    if subschema_has_unsupported_keywords(root, sub, depth + 1, visited_refs) {
                        return true;
                    }
                }
            }
            sub => {
                if subschema_has_unsupported_keywords(root, sub, depth + 1, visited_refs) {
                    return true;
                }
            }
        }
    }
    for comb in ["allOf", "anyOf", "oneOf"] {
        if let Some(JsonValue::Array(subs)) = spec.get(comb) {
            for sub in subs {
                if subschema_has_unsupported_keywords(root, sub, depth + 1, visited_refs) {
                    return true;
                }
            }
        }
    }
    if let Some(not_sub) = spec.get("not")
        && subschema_has_unsupported_keywords(root, not_sub, depth + 1, visited_refs)
    {
        return true;
    }
    false
}

/// Validates `args` against a server-supplied JSON Schema.
pub fn validate_tool_args(parameters: &JsonValue, args: &JsonValue) -> Vec<String> {
    if !matches!(args, JsonValue::Object(_)) {
        return vec![format!(
            "arguments must be a JSON object (got {})",
            json_type_name(args)
        )];
    }
    if !matches!(parameters, JsonValue::Object(_)) {
        return Vec::new();
    }
    let serialized = stringify_json(parameters);
    if serialized.len() > MAX_VALIDATION_SCHEMA_CHARS {
        return Vec::new();
    }
    let mut issues = Vec::new();
    let mut active_refs = Vec::new();
    validate_node(
        parameters,
        parameters,
        args,
        "",
        0,
        &mut active_refs,
        &mut issues,
    );
    if issues.len() > MAX_ISSUES {
        let extra = issues.len() - MAX_ISSUES;
        issues.truncate(MAX_ISSUES);
        issues.push(format!("... and {extra} more issue(s)"));
    }
    issues
}

fn json_type_name(v: &JsonValue) -> &'static str {
    match v {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

fn is_json_integer(v: &JsonValue) -> bool {
    let JsonValue::Number(s) = v else {
        return false;
    };
    if s.parse::<i64>().is_ok() || s.parse::<u64>().is_ok() {
        return true;
    }
    if let Ok(f) = s.parse::<f64>() {
        return f.is_finite() && f.fract() == 0.0;
    }
    false
}

fn matches_schema_type(expected: &str, v: &JsonValue) -> bool {
    match expected {
        "string" => matches!(v, JsonValue::String(_)),
        "integer" => is_json_integer(v),
        "number" => matches!(v, JsonValue::Number(_)),
        "boolean" => matches!(v, JsonValue::Bool(_)),
        "array" => matches!(v, JsonValue::Array(_)),
        "object" => matches!(v, JsonValue::Object(_)),
        "null" => matches!(v, JsonValue::Null),
        _ => true,
    }
}

fn json_values_equal(a: &JsonValue, b: &JsonValue) -> bool {
    match (a, b) {
        (JsonValue::Null, JsonValue::Null) => true,
        (JsonValue::Bool(x), JsonValue::Bool(y)) => x == y,
        (JsonValue::String(x), JsonValue::String(y)) => x == y,
        (JsonValue::Number(x), JsonValue::Number(y)) => {
            if x == y {
                return true;
            }
            match (x.parse::<f64>(), y.parse::<f64>()) {
                (Ok(fx), Ok(fy)) => fx == fy,
                _ => false,
            }
        }
        (JsonValue::Array(xa), JsonValue::Array(ya)) => {
            xa.len() == ya.len()
                && xa
                    .iter()
                    .zip(ya.iter())
                    .all(|(x, y)| json_values_equal(x, y))
        }
        (JsonValue::Object(xm), JsonValue::Object(ym)) => {
            xm.len() == ym.len()
                && xm
                    .iter()
                    .all(|(k, xv)| ym.get(k).is_some_and(|yv| json_values_equal(xv, yv)))
        }
        _ => false,
    }
}

fn push_issue(issues: &mut Vec<String>, path: &str, msg: String) {
    if path.is_empty() {
        issues.push(msg);
    } else {
        issues.push(format!("{msg} (at '{path}')"));
    }
}

fn join_path(base: &str, seg: &str) -> String {
    if base.is_empty() {
        seg.to_string()
    } else {
        format!("{base}/{seg}")
    }
}

fn validate_node(
    root: &JsonValue,
    schema: &JsonValue,
    value: &JsonValue,
    path: &str,
    depth: usize,
    active_refs: &mut Vec<String>,
    issues: &mut Vec<String>,
) {
    if depth > MAX_SCHEMA_DEPTH {
        return;
    }
    match schema {
        JsonValue::Bool(true) => return,
        JsonValue::Bool(false) => {
            push_issue(issues, path, String::from("value is disallowed by schema"));
            return;
        }
        _ => {}
    }
    let Some(spec) = schema.as_object() else {
        return;
    };

    // Local JSON Pointer `$ref` resolution with cycle guard (Draft 2020-12 allows sibling keywords)
    if let Some(ref_str) = spec.get("$ref").and_then(JsonValue::as_str)
        && !active_refs.iter().any(|r| r == ref_str)
        && let Some(target) = resolve_local_ref(root, ref_str)
    {
        active_refs.push(ref_str.to_string());
        validate_node(root, target, value, path, depth + 1, active_refs, issues);
        active_refs.pop();
    }

    // type
    if let Some(ty) = spec.get("type") {
        let type_ok = match ty {
            JsonValue::String(t) => matches_schema_type(t, value),
            JsonValue::Array(arr) => arr
                .iter()
                .filter_map(JsonValue::as_str)
                .any(|t| matches_schema_type(t, value)),
            _ => true,
        };
        if !type_ok {
            push_issue(
                issues,
                path,
                format!(
                    "{} is not of type {}",
                    brief(&stringify_json(value), 80),
                    brief(&stringify_json(ty), 80)
                ),
            );
            return;
        }
    }

    // enum
    if let Some(JsonValue::Array(enum_vals)) = spec.get("enum")
        && !enum_vals.iter().any(|ev| json_values_equal(ev, value))
    {
        push_issue(
            issues,
            path,
            format!(
                "{} is not one of {}",
                brief(&stringify_json(value), 80),
                brief(&stringify_json(&JsonValue::Array(enum_vals.clone())), 120)
            ),
        );
    }

    // const
    if let Some(const_val) = spec.get("const")
        && !json_values_equal(const_val, value)
    {
        push_issue(
            issues,
            path,
            format!(
                "{} does not match const {}",
                brief(&stringify_json(value), 80),
                brief(&stringify_json(const_val), 80)
            ),
        );
    }

    // Numeric constraints
    if let Some(num) = value.as_f64() {
        if let Some(min) = spec.get("minimum").and_then(JsonValue::as_f64)
            && num < min
        {
            push_issue(issues, path, format!("{num} is less than the minimum of {min}"));
        }
        if let Some(max) = spec.get("maximum").and_then(JsonValue::as_f64)
            && num > max
        {
            push_issue(issues, path, format!("{num} is greater than the maximum of {max}"));
        }
        if let Some(emin) = spec.get("exclusiveMinimum").and_then(JsonValue::as_f64)
            && num <= emin
        {
            push_issue(
                issues,
                path,
                format!("{num} must be strictly greater than {emin}"),
            );
        }
        if let Some(emax) = spec.get("exclusiveMaximum").and_then(JsonValue::as_f64)
            && num >= emax
        {
            push_issue(
                issues,
                path,
                format!("{num} must be strictly less than {emax}"),
            );
        }
    }

    // String constraints
    if let Some(s) = value.as_str() {
        let len = s.chars().count();
        if let Some(min_len) = spec.get("minLength").and_then(JsonValue::as_u64)
            && (len as u64) < min_len
        {
            push_issue(
                issues,
                path,
                format!("string length {len} is less than minLength {min_len}"),
            );
        }
        if let Some(max_len) = spec.get("maxLength").and_then(JsonValue::as_u64)
            && (len as u64) > max_len
        {
            push_issue(
                issues,
                path,
                format!("string length {len} exceeds maxLength {max_len}"),
            );
        }
    }

    // Array constraints
    if let Some(arr) = value.as_array() {
        if let Some(min_items) = spec.get("minItems").and_then(JsonValue::as_u64)
            && (arr.len() as u64) < min_items
        {
            push_issue(
                issues,
                path,
                format!("array length {} is less than minItems {min_items}", arr.len()),
            );
        }
        if let Some(max_items) = spec.get("maxItems").and_then(JsonValue::as_u64)
            && (arr.len() as u64) > max_items
        {
            push_issue(
                issues,
                path,
                format!("array length {} exceeds maxItems {max_items}", arr.len()),
            );
        }
        if let Some(items_schema) = spec.get("items") {
            match items_schema {
                JsonValue::Array(tuple_schemas) => {
                    for (idx, item) in arr.iter().enumerate() {
                        if let Some(sub) = tuple_schemas.get(idx) {
                            let child_path = join_path(path, &idx.to_string());
                            validate_node(root, sub, item, &child_path, depth + 1, active_refs, issues);
                        }
                    }
                }
                sub => {
                    for (idx, item) in arr.iter().enumerate() {
                        let child_path = join_path(path, &idx.to_string());
                        validate_node(root, sub, item, &child_path, depth + 1, active_refs, issues);
                    }
                }
            }
        }
    }

    // Object constraints
    if let Some(obj) = value.as_object() {
        if let Some(JsonValue::Array(req)) = spec.get("required") {
            for r in req {
                if let Some(k) = r.as_str()
                    && !obj.contains_key(k)
                {
                    push_issue(issues, path, format!("'{k}' is a required property"));
                }
            }
        }
        let props = spec.get("properties").and_then(JsonValue::as_object);
        let has_pattern_props = spec
            .get("patternProperties")
            .and_then(JsonValue::as_object)
            .is_some_and(|m| !m.is_empty());

        for (k, v) in obj {
            let child_path = join_path(path, k);
            if let Some(prop_schema) = props.and_then(|p| p.get(k)) {
                validate_node(
                    root,
                    prop_schema,
                    v,
                    &child_path,
                    depth + 1,
                    active_refs,
                    issues,
                );
            } else if !has_pattern_props
                && let Some(addl) = spec.get("additionalProperties")
            {
                match addl {
                    JsonValue::Bool(false) => {
                        push_issue(
                            issues,
                            path,
                            format!("Additional properties are not allowed ('{k}' was unexpected)"),
                        );
                    }
                    JsonValue::Bool(true) => {}
                    sub_schema => {
                        validate_node(
                            root,
                            sub_schema,
                            v,
                            &child_path,
                            depth + 1,
                            active_refs,
                            issues,
                        );
                    }
                }
            }
        }
    }

    // Combinators: allOf, anyOf, oneOf, not
    if let Some(JsonValue::Array(all_of)) = spec.get("allOf") {
        for sub in all_of {
            validate_node(root, sub, value, path, depth + 1, active_refs, issues);
        }
    }
    if let Some(JsonValue::Array(any_of)) = spec.get("anyOf")
        && !any_of.is_empty()
    {
        let matched = any_of.iter().any(|sub| {
            let mut sub_issues = Vec::new();
            let mut sub_refs = active_refs.clone();
            validate_node(
                root,
                sub,
                value,
                path,
                depth + 1,
                &mut sub_refs,
                &mut sub_issues,
            );
            sub_issues.is_empty()
        });
        if !matched {
            push_issue(
                issues,
                path,
                format!(
                    "{} is not valid under any of the given schemas",
                    brief(&stringify_json(value), 80)
                ),
            );
        }
    }
    if let Some(JsonValue::Array(one_of)) = spec.get("oneOf")
        && !one_of.is_empty()
    {
        // Fail open whenever any branch relies on an unsupported validation keyword or external $ref
        // so we never falsely reject valid tool calls (e.g. Pydantic/Zod pattern-distinguished unions).
        let has_unsupported = one_of.iter().any(|sub| {
            let mut visited = Vec::new();
            subschema_has_unsupported_keywords(root, sub, depth + 1, &mut visited)
        });
        if !has_unsupported {
            let count = one_of
                .iter()
                .filter(|sub| {
                    let mut sub_issues = Vec::new();
                    let mut sub_refs = active_refs.clone();
                    validate_node(
                        root,
                        sub,
                        value,
                        path,
                        depth + 1,
                        &mut sub_refs,
                        &mut sub_issues,
                    );
                    sub_issues.is_empty()
                })
                .count();
            if count != 1 {
                push_issue(
                    issues,
                    path,
                    format!(
                        "{} matched {count} schemas in oneOf (expected exactly 1)",
                        brief(&stringify_json(value), 80)
                    ),
                );
            }
        }
    }
    if let Some(not_schema) = spec.get("not") {
        let mut visited = Vec::new();
        if !subschema_has_unsupported_keywords(root, not_schema, depth + 1, &mut visited) {
            let mut sub_issues = Vec::new();
            let mut sub_refs = active_refs.clone();
            validate_node(
                root,
                not_schema,
                value,
                path,
                depth + 1,
                &mut sub_refs,
                &mut sub_issues,
            );
            if sub_issues.is_empty() {
                push_issue(
                    issues,
                    path,
                    format!(
                        "{} should not match the 'not' schema",
                        brief(&stringify_json(value), 80)
                    ),
                );
            }
        }
    }
}

pub fn resolve_invoke_target<'a>(
    catalog: &'a McpCatalog,
    tool: &str,
    server: Option<&str>,
) -> Result<&'a VirtualToolEntry, String> {
    if is_reserved_control_name(tool) {
        return Err(format!(
            "ERROR: '{tool}' is a direct top-level tool, not an MCP server endpoint. Call {tool}(...) directly instead of passing it to mcp_call_tool."
        ));
    }
    let server_key = server.map(clean_token);
    if let Some(vtool) = catalog.tools.get(tool) {
        if let Some(ref sk) = server_key
            && &vtool.server_name != sk
        {
            return Err(format!(
                "ERROR: tool '{tool}' belongs to server '{}', not '{}'.",
                vtool.server_name,
                server.unwrap_or("")
            ));
        }
        return Ok(vtool);
    }
    if let Some(ref sk) = server_key {
        let matches: Vec<&VirtualToolEntry> = catalog
            .tools
            .values()
            .filter(|v| &v.server_name == sk && v.tool_name == tool)
            .collect();
        return match matches.len() {
            1 => Ok(matches[0]),
            0 => Err(format!(
                "ERROR: server '{}' has no tool named '{tool}'. Use mcp_list_tools to find exact names.",
                server.unwrap_or("")
            )),
            _ => {
                let mut names: Vec<&str> = matches.iter().map(|v| v.virtual_name.as_str()).collect();
                names.sort();
                Err(format!(
                    "ERROR: server '{}' has multiple tools named '{tool}': {}. Use an exact name from mcp_list_tools.",
                    server.unwrap_or(""),
                    names.join(", ")
                ))
            }
        };
    }
    let matches: Vec<&VirtualToolEntry> = catalog
        .tools
        .values()
        .filter(|v| v.tool_name == tool)
        .collect();
    match matches.len() {
        1 => Ok(matches[0]),
        0 => Err(format!(
            "ERROR: unknown MCP tool '{tool}'. Call mcp_list_tools to discover endpoints, then pass the exact name to mcp_call_tool."
        )),
        _ => {
            let mut names: Vec<&str> = matches.iter().map(|v| v.virtual_name.as_str()).collect();
            names.sort();
            Err(format!(
                "ERROR: tool '{tool}' is ambiguous across servers: {}. Pass 'server' or use an exact name from mcp_list_tools.",
                names.join(", ")
            ))
        }
    }
}

pub fn format_search_result(result: &JsonValue, enabled: &[String]) -> String {
    let mut lines = Vec::new();
    let matches = result
        .get("matches")
        .and_then(JsonValue::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let total = result.get("total").and_then(JsonValue::as_u64).unwrap_or(0);
    let next_offset = result.get("next_offset").and_then(JsonValue::as_u64);
    let discovery = result
        .get("discovery")
        .and_then(JsonValue::as_object)
        .cloned()
        .unwrap_or_default();
    let config_error = result
        .get("config_error")
        .and_then(JsonValue::as_str)
        .filter(|s| !s.is_empty());

    for item in matches {
        let name = item.get("name").and_then(JsonValue::as_str).unwrap_or("");
        let desc = item
            .get("description")
            .and_then(JsonValue::as_str)
            .unwrap_or("");
        let tag = if enabled.iter().any(|e| e == name) {
            " [enabled]"
        } else {
            ""
        };
        lines.push(format!("{name}{tag} — {}", brief(desc, 200)));
    }
    if lines.is_empty() {
        if total > 0 {
            lines.push(format!(
                "No results on this page; {total} matches total. Retry with offset=0."
            ));
        } else if discovery.is_empty() && config_error.is_none() {
            lines.push(String::from("No MCP servers configured."));
        } else {
            lines.push(String::from("No matching MCP tools in the loaded catalog."));
        }
    }
    if let Some(no) = next_offset {
        lines.push(format!(
            "More matches: use offset={no} with the same query and server ({total} total)."
        ));
    }
    for (server, status_val) in &discovery {
        let status = status_val.as_str().unwrap_or("");
        if status == "queued" || status == "running" {
            lines.push(format!("{server}: discovery pending; retry search shortly."));
        } else if status == "disabled" {
            lines.push(format!("{server}: disabled."));
        } else if status == "backoff" {
            lines.push(format!(
                "{server}: discovery retry delayed; see mcp_status."
            ));
        } else if let Some(rest) = status.strip_prefix("error:") {
            lines.push(format!(
                "{server}: discovery failed — {}. See mcp_status.",
                brief(rest, 200)
            ));
        }
    }
    if let Some(err) = config_error {
        lines.push(format!("Config error: {}", brief(err, 200)));
    }
    lines.join("\n")
}

pub fn format_detach_message(
    tool_name: &str,
    args: &JsonValue,
    phase: &str,
    invocation_id: &str,
) -> String {
    let target = if tool_name == "mcp_call_tool" {
        args.get("tool")
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    } else {
        None
    };
    if phase == "init" {
        if let Some(t) = target {
            return format!(
                "MCP servers are still initializing (invocation {invocation_id}, exceeded tool deadline). \
Your mcp_call_tool('{t}') call is queued and will execute automatically once initialization completes; \
you will be notified via an interrupt with the result."
            );
        }
        return format!(
            "MCP servers are still initializing (invocation {invocation_id}, exceeded tool deadline). \
Your {tool_name} request is running in the background and you will be notified automatically \
via an interrupt once initialization completes and the result is ready."
        );
    }
    if let Some(t) = target {
        return format!(
            "MCP tool '{t}' is still running in the background (invocation {invocation_id}, exceeded tool deadline). \
You will be notified automatically via an interrupt when it completes."
        );
    }
    if is_reserved_control_name(tool_name) {
        return format!(
            "MCP operation {tool_name} is still running in the background (invocation {invocation_id}, exceeded tool deadline). \
You will be notified automatically via an interrupt when it completes."
        );
    }
    format!(
        "MCP tool '{tool_name}' is still running in the background (invocation {invocation_id}, exceeded tool deadline). \
You will be notified automatically via an interrupt when it completes."
    )
}

pub fn format_interrupt_header(
    tool_name: &str,
    args: &JsonValue,
    virtual_name: Option<&str>,
    invocation_id: &str,
) -> String {
    let label = match tool_name {
        "mcp_call_tool" => {
            let t = virtual_name
                .or_else(|| args.get("tool").and_then(JsonValue::as_str))
                .unwrap_or("");
            if t.is_empty() {
                String::from("mcp_call_tool")
            } else {
                format!("mcp_call_tool({t})")
            }
        }
        "mcp_list_tools" => {
            let mut parts = Vec::new();
            if let Some(q) = args
                .get("query")
                .and_then(JsonValue::as_str)
                .filter(|s| !s.is_empty())
            {
                parts.push(format!("query='{q}'"));
            }
            if let Some(s) = args
                .get("server")
                .and_then(JsonValue::as_str)
                .filter(|s| !s.is_empty())
            {
                parts.push(format!("server='{s}'"));
            }
            if parts.is_empty() {
                String::from("mcp_list_tools")
            } else {
                format!("mcp_list_tools({})", parts.join(", "))
            }
        }
        "mcp_tool_schema" => {
            if let Some(arr) = args.get("tools").and_then(JsonValue::as_array)
                && !arr.is_empty()
            {
                let names: Vec<&str> = arr.iter().take(4).filter_map(JsonValue::as_str).collect();
                format!("mcp_tool_schema({})", names.join(", "))
            } else {
                String::from("mcp_tool_schema")
            }
        }
        "mcp_enable_tool" => {
            if let Some(arr) = args.get("tool").and_then(JsonValue::as_array)
                && !arr.is_empty()
            {
                let names: Vec<&str> = arr.iter().take(4).filter_map(JsonValue::as_str).collect();
                format!("mcp_enable_tool({})", names.join(", "))
            } else {
                String::from("mcp_enable_tool")
            }
        }
        other => other.to_string(),
    };
    if invocation_id.is_empty() {
        label
    } else {
        format!("{invocation_id} | {label}")
    }
}

pub fn ensure_blank_line_before_fences(text: &str) -> String {
    if !text.contains("```") {
        return text.to_string();
    }
    let mut out: Vec<&str> = Vec::new();
    let mut open_fence_len = 0usize;
    for line in text.split('\n') {
        let stripped = line.trim_start_matches(' ');
        let leading_spaces = line.len() - stripped.len();
        if leading_spaces <= 3 && stripped.starts_with("```") {
            let ticks = stripped.bytes().take_while(|&b| b == b'`').count();
            let rest = &stripped[ticks..];
            if open_fence_len == 0 {
                if !rest.contains('`') {
                    if let Some(prev) = out.last()
                        && !prev.trim().is_empty()
                    {
                        out.push("");
                    }
                    open_fence_len = ticks;
                }
            } else if ticks >= open_fence_len && rest.trim().is_empty() {
                open_fence_len = 0;
            }
        }
        out.push(line);
    }
    out.join("\n")
}

pub fn format_mcp_interrupt(header: &str, body: &str, kind: &str) -> String {
    let body_text = body.trim();
    let tag = format!("[MCP background {kind}: {header}]");
    let full = if body_text.is_empty() {
        tag
    } else {
        format!("{tag}\n{body_text}")
    };
    ensure_blank_line_before_fences(&full)
}

pub fn default_empty_object() -> JsonValue {
    JsonValue::Object(BTreeMap::new())
}

fn strip_schema_boilerplate_node(
    v: &JsonValue,
    is_root: bool,
    prop_name: Option<&str>,
) -> JsonValue {
    match v {
        JsonValue::Object(map) => {
            let mut out = BTreeMap::new();
            for (k, val) in map {
                if k == "$schema" {
                    continue;
                }
                if k == "required" && matches!(val, JsonValue::Array(arr) if arr.is_empty()) {
                    continue;
                }
                if is_root
                    && k == "additionalProperties"
                    && matches!(val, JsonValue::Bool(false))
                {
                    continue;
                }
                if let Some(pname) = prop_name
                    && k == "title"
                    && let Some(title_str) = val.as_str()
                    && clean_token(title_str) == clean_token(pname)
                {
                    continue;
                }
                if k == "properties"
                    && let JsonValue::Object(props) = val
                {
                    if props.is_empty() && !map.contains_key("patternProperties") {
                        continue;
                    }
                    let mut cleaned_props = BTreeMap::new();
                    for (pk, pv) in props {
                        cleaned_props.insert(
                            pk.clone(),
                            strip_schema_boilerplate_node(pv, false, Some(pk)),
                        );
                    }
                    out.insert(k.clone(), JsonValue::Object(cleaned_props));
                    continue;
                }
                let cleaned_val = match k.as_str() {
                    "$defs" | "definitions" | "patternProperties" => {
                        if let JsonValue::Object(defs) = val {
                            let mut cleaned_defs = BTreeMap::new();
                            for (dk, dv) in defs {
                                cleaned_defs.insert(
                                    dk.clone(),
                                    strip_schema_boilerplate_node(dv, false, None),
                                );
                            }
                            JsonValue::Object(cleaned_defs)
                        } else {
                            strip_schema_boilerplate_node(val, false, None)
                        }
                    }
                    _ => strip_schema_boilerplate_node(val, false, None),
                };
                out.insert(k.clone(), cleaned_val);
            }
            JsonValue::Object(out)
        }
        JsonValue::Array(arr) => JsonValue::Array(
            arr.iter()
                .map(|item| strip_schema_boilerplate_node(item, false, None))
                .collect(),
        ),
        other => other.clone(),
    }
}

pub fn strip_schema_boilerplate(parameters: &JsonValue) -> JsonValue {
    strip_schema_boilerplate_node(parameters, true, None)
}

fn summarize_schema_type(schema: &JsonValue) -> String {
    let Some(obj) = schema.as_object() else {
        return String::from("any");
    };
    if let Some(ref_str) = obj.get("$ref").and_then(JsonValue::as_str) {
        let name = ref_str.rsplit('/').next().unwrap_or(ref_str);
        return name.to_string();
    }
    if let Some(ty) = obj.get("type") {
        match ty {
            JsonValue::String(t) if t == "array" => {
                if let Some(items) = obj.get("items") {
                    let inner = summarize_schema_type(items);
                    return format!("{inner}[]");
                }
                return String::from("array");
            }
            JsonValue::String(t) => return t.clone(),
            JsonValue::Array(arr) => {
                let parts: Vec<&str> = arr.iter().filter_map(JsonValue::as_str).collect();
                if !parts.is_empty() {
                    return parts.join("|");
                }
            }
            _ => {}
        }
    }
    for comb in ["anyOf", "oneOf"] {
        if let Some(JsonValue::Array(alts)) = obj.get(comb)
            && !alts.is_empty()
        {
            let mut types = Vec::new();
            for alt in alts {
                let t = summarize_schema_type(alt);
                if !types.contains(&t) {
                    types.push(t);
                }
            }
            if !types.is_empty() && types.len() <= 4 {
                return types.join("|");
            }
            return String::from("union");
        }
    }
    if obj.contains_key("enum") {
        return String::from("enum");
    }
    if obj.contains_key("const") {
        return String::from("const");
    }
    String::from("any")
}

/// Format an MCP tool parameter schema compactly: a concise 1-line parameter summary
/// followed by a single-line JSON schema with redundant boilerplate stripped.
pub fn format_compact_schema(parameters: &JsonValue) -> String {
    let cleaned = strip_schema_boilerplate(parameters);
    let compact_json = stringify_json(&cleaned);

    let summary_line = if let Some(obj) = cleaned.as_object() {
        let required: Vec<&str> = obj
            .get("required")
            .and_then(JsonValue::as_array)
            .map(|arr| arr.iter().filter_map(JsonValue::as_str).collect())
            .unwrap_or_default();
        if let Some(JsonValue::Object(props)) = obj.get("properties")
            && !props.is_empty()
        {
            let mut req_items = Vec::new();
            let mut opt_items = Vec::new();
            for (k, v) in props {
                let ty = summarize_schema_type(v);
                if required.iter().any(|r| *r == k.as_str()) {
                    req_items.push(format!("{k}* ({ty})"));
                } else {
                    opt_items.push(format!("{k} ({ty})"));
                }
            }
            req_items.extend(opt_items);
            format!("params: {}", req_items.join(", "))
        } else {
            String::from("params: (none)")
        }
    } else {
        String::from("params: (none)")
    };

    format!("{summary_line}\nschema: {compact_json}")
}
