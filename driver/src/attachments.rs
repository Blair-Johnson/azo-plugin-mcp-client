use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64_STANDARD;
use serde_json::{Value, json};

pub const MAX_ATTACHMENTS: usize = 8;
pub const MAX_ATTACHMENT_BYTES_EACH: usize = 10 * 1024 * 1024;
pub const MAX_ATTACHMENT_BYTES_TOTAL: usize = 20 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedAttachment {
    pub media_type: String,
    pub data: Vec<u8>,
    pub filename: Option<String>,
    pub source_path: String,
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
    pub fn to_json(&self) -> Value {
        json!({
            "digest": self.digest,
            "mime_type": self.mime_type,
            "filename": self.filename,
            "size_bytes": self.size_bytes,
            "source_path": self.source_path,
        })
    }
}

pub fn normalize_mime(raw: Option<&str>) -> String {
    let mt = raw
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if mt == "image/jpg" {
        String::from("image/jpeg")
    } else {
        mt
    }
}

fn is_valid_mime(mime: &str) -> bool {
    let Some((t, s)) = mime.split_once('/') else {
        return false;
    };
    if t.is_empty() || s.is_empty() || s.contains('/') {
        return false;
    }
    let valid_part = |p: &str| {
        p.bytes().all(|b| {
            b.is_ascii_lowercase()
                || b.is_ascii_digit()
                || matches!(b, b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-')
        })
    };
    valid_part(t) && valid_part(s)
}

fn is_native_image_mime(mime: &str) -> bool {
    matches!(
        mime,
        "image/png" | "image/jpeg" | "image/gif" | "image/webp" | "application/pdf"
    )
}

pub fn sniff_media_type(bytes: &[u8]) -> Option<&'static str> {
    if bytes.len() >= 8 && &bytes[..8] == b"\x89PNG\r\n\x1a\n" {
        return Some("image/png");
    }
    if bytes.len() >= 3 && bytes[..3] == [0xFF, 0xD8, 0xFF] {
        return Some("image/jpeg");
    }
    if bytes.len() >= 6 && (&bytes[..6] == b"GIF87a" || &bytes[..6] == b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if bytes.len() >= 5 && &bytes[..5] == b"%PDF-" {
        return Some("application/pdf");
    }
    if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WAVE" {
        return Some("audio/wav");
    }
    if bytes.len() >= 4 && &bytes[..4] == b"OggS" {
        return Some("audio/ogg");
    }
    if bytes.len() >= 4 && &bytes[..4] == b"fLaC" {
        return Some("audio/flac");
    }
    if bytes.len() >= 3 && (&bytes[..3] == b"ID3" || (bytes[0] == 0xFF && (bytes[1] & 0xE0) == 0xE0))
    {
        return Some("audio/mpeg");
    }
    None
}

fn guess_mime_from_uri(uri: &str) -> Option<&'static str> {
    let clean = uri.split('?').next()?.split('#').next()?;
    let ext = clean.rsplit('.').next()?.to_ascii_lowercase();
    match ext.as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        "svg" => Some("image/svg+xml"),
        "pdf" => Some("application/pdf"),
        "wav" => Some("audio/wav"),
        "mp3" => Some("audio/mpeg"),
        "ogg" => Some("audio/ogg"),
        "flac" => Some("audio/flac"),
        "mp4" => Some("video/mp4"),
        "txt" => Some("text/plain"),
        "json" => Some("application/json"),
        "csv" => Some("text/csv"),
        _ => None,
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

pub fn decode_mcp_attachment(
    raw_data: Option<&Value>,
    raw_mime: Option<&Value>,
    source_uri: &str,
) -> Result<DecodedAttachment, String> {
    let Some(data_str) = raw_data.and_then(Value::as_str).map(str::trim) else {
        return Err(String::from("missing base64 payload"));
    };
    if data_str.is_empty() {
        return Err(String::from("missing base64 payload"));
    }

    let mut b64_slice = data_str;
    let mut mime = normalize_mime(raw_mime.and_then(Value::as_str));

    if b64_slice.starts_with("data:") {
        let prefix_end = floor_char_boundary(b64_slice, 128);
        if let Some(pos) = b64_slice[..prefix_end].find(";base64,") {
            let header = &b64_slice[5..pos];
            b64_slice = &b64_slice[pos + 8..];
            if mime.is_empty() || mime.ends_with("/*") {
                mime = normalize_mime(Some(header));
            }
        }
    }

    let cleaned: String = b64_slice.chars().filter(|c| !c.is_whitespace()).collect();
    if cleaned.is_empty() {
        return Err(String::from("missing base64 payload"));
    }
    if cleaned.len() > (MAX_ATTACHMENT_BYTES_EACH * 4 / 3) + 64 {
        return Err(format!(
            "payload exceeds {MAX_ATTACHMENT_BYTES_EACH}-byte attachment limit"
        ));
    }

    let raw_bytes = B64_STANDARD
        .decode(cleaned.as_bytes())
        .map_err(|_| String::from("invalid base64 data"))?;

    if raw_bytes.is_empty() {
        return Err(String::from("empty payload"));
    }
    if raw_bytes.len() > MAX_ATTACHMENT_BYTES_EACH {
        return Err(format!(
            "payload ({} bytes) exceeds {MAX_ATTACHMENT_BYTES_EACH}-byte limit",
            raw_bytes.len()
        ));
    }

    let sniffed = sniff_media_type(&raw_bytes);
    if mime.is_empty() || mime.ends_with("/*") || mime == "application/octet-stream" {
        if let Some(s) = sniffed {
            mime = s.to_string();
        } else if !source_uri.is_empty()
            && let Some(guessed) = guess_mime_from_uri(source_uri)
        {
            mime = guessed.to_string();
        }
    } else if let Some(s) = sniffed
        && is_native_image_mime(s)
        && is_native_image_mime(&mime)
        && mime != s
    {
        mime = s.to_string();
    }

    if mime.is_empty() || mime == "application/octet-stream" || !is_valid_mime(&mime) {
        let shown = if mime.is_empty() { "unknown" } else { &mime };
        return Err(format!("unsupported or missing media type '{shown}'"));
    }

    let filename = if !source_uri.is_empty() {
        let cand = source_uri
            .rsplit('/')
            .next()
            .unwrap_or("")
            .split('?')
            .next()
            .unwrap_or("")
            .split('#')
            .next()
            .unwrap_or("")
            .trim();
        if !cand.is_empty()
            && cand != "."
            && cand != ".."
            && !cand.contains('/')
            && !cand.contains('\\')
            && !cand.contains('\0')
        {
            Some(cand.chars().take(120).collect())
        } else {
            None
        }
    } else {
        None
    };

    Ok(DecodedAttachment {
        media_type: mime,
        data: raw_bytes,
        filename,
        source_path: source_uri.to_string(),
    })
}

pub fn extract_call_result(
    server_name: &str,
    tool_name: &str,
    result: &Value,
) -> (String, Vec<DecodedAttachment>) {
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let prefix = if is_error {
        "MCP TOOL ERROR"
    } else {
        "MCP TOOL RESULT"
    };
    let mut lines = vec![format!("{prefix}: {server_name}/{tool_name}")];
    let mut attachments: Vec<DecodedAttachment> = Vec::new();
    let mut used_bytes: usize = 0;

    let mut try_attach = |kind: &str, raw_data: Option<&Value>, raw_mime: Option<&Value>, uri: &str| -> String {
        if attachments.len() >= MAX_ATTACHMENTS {
            return format!(
                "[{kind} omitted: exceeds {MAX_ATTACHMENTS}-attachment limit per tool call]"
            );
        }
        match decode_mcp_attachment(raw_data, raw_mime, uri) {
            Err(reason) => {
                let mime_note = raw_mime
                    .and_then(Value::as_str)
                    .map(|m| format!("; mimeType={m}"))
                    .unwrap_or_default();
                let uri_note = if uri.is_empty() {
                    String::new()
                } else {
                    format!("; uri={uri}")
                };
                format!("[{kind} omitted: {reason}{mime_note}{uri_note}]")
            }
            Ok(att) => {
                if used_bytes.saturating_add(att.data.len()) > MAX_ATTACHMENT_BYTES_TOTAL {
                    return format!(
                        "[{kind} omitted: total attachments exceed {MAX_ATTACHMENT_BYTES_TOTAL}-byte limit]"
                    );
                }
                let len = att.data.len();
                let media_type = att.media_type.clone();
                let fname = att.filename.clone();
                used_bytes += len;
                attachments.push(att);
                let uri_note = if uri.is_empty() {
                    String::new()
                } else {
                    format!(", uri={uri}")
                };
                if let Some(f) = fname {
                    format!("[attached {kind}: {f} ({media_type}, {len} bytes{uri_note})]")
                } else {
                    format!("[attached {kind} ({media_type}, {len} bytes{uri_note})]")
                }
            }
        }
    };

    let content = result.get("content").and_then(Value::as_array);
    let structured = result.get("structuredContent").filter(|v| !v.is_null());

    if let Some(blocks) = content
        && !blocks.is_empty()
    {
        for (idx, block) in blocks.iter().enumerate() {
            let Some(bobj) = block.as_object() else {
                let dumped = serde_json::to_string_pretty(block).unwrap_or_default();
                lines.push(format!("\n[{}] {dumped}", idx + 1));
                continue;
            };
            match bobj.get("type").and_then(Value::as_str) {
                Some("text") => {
                    let t = bobj.get("text").and_then(Value::as_str).unwrap_or("");
                    lines.push(t.to_string());
                }
                Some("image") => {
                    lines.push(try_attach(
                        "image",
                        bobj.get("data"),
                        bobj.get("mimeType"),
                        "",
                    ));
                }
                Some("audio") => {
                    lines.push(try_attach(
                        "audio",
                        bobj.get("data"),
                        bobj.get("mimeType"),
                        "",
                    ));
                }
                Some("resource") => {
                    let res = bobj.get("resource").unwrap_or(block);
                    if let Some(robj) = res.as_object()
                        && robj.get("blob").and_then(Value::as_str).is_some()
                    {
                        let uri = robj.get("uri").and_then(Value::as_str).unwrap_or("");
                        lines.push(try_attach(
                            "resource",
                            robj.get("blob"),
                            robj.get("mimeType"),
                            uri,
                        ));
                    } else {
                        let dumped = serde_json::to_string_pretty(res).unwrap_or_default();
                        lines.push(format!("[resource content]\n{dumped}"));
                    }
                }
                _ => {
                    let dumped = serde_json::to_string_pretty(block).unwrap_or_default();
                    lines.push(dumped);
                }
            }
        }
    }

    if let Some(sc) = structured {
        let dumped = serde_json::to_string_pretty(sc).unwrap_or_default();
        lines.push(format!("\nstructuredContent:\n{dumped}"));
    }

    if content.is_none_or(Vec::is_empty) && structured.is_none() {
        let dumped = serde_json::to_string_pretty(result).unwrap_or_default();
        lines.push(dumped);
    }

    (lines.join("\n"), attachments)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_png_and_data_uri_and_sniffs_mislabeled_mime() {
        let png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR";
        let b64 = B64_STANDARD.encode(png_bytes);
        let data_uri = format!("data:image/jpeg;base64,{b64}");

        let att = decode_mcp_attachment(
            Some(&Value::String(data_uri)),
            Some(&Value::String("image/jpeg".into())),
            "file:///tmp/screenshot.png",
        )
        .unwrap();
        assert_eq!(att.media_type, "image/png");
        assert_eq!(att.data, png_bytes);
        assert_eq!(att.filename.as_deref(), Some("screenshot.png"));
    }

    #[test]
    fn extract_call_result_handles_text_image_and_structured() {
        let png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR";
        let b64 = B64_STANDARD.encode(png_bytes);
        let res = json!({
            "content": [
                {"type": "text", "text": "hello world"},
                {"type": "image", "data": b64, "mimeType": "image/png"}
            ],
            "structuredContent": {"ok": true}
        });
        let (text, atts) = extract_call_result("demo", "snap", &res);
        assert!(text.contains("MCP TOOL RESULT: demo/snap"));
        assert!(text.contains("hello world"));
        assert!(text.contains("[attached image (image/png,"));
        assert!(text.contains("structuredContent:"));
        assert_eq!(atts.len(), 1);
        assert_eq!(atts[0].media_type, "image/png");
    }

    #[test]
    fn decode_mcp_attachment_handles_multibyte_utf8_straddling_byte_128() {
        // Construct a `data:` string whose multi-byte UTF-8 char straddles byte index 128
        // (126 ASCII bytes + 4-byte emoji occupies bytes 126..130, so byte 128 is mid-char).
        let mut s = String::from("data:");
        while s.len() < 126 {
            s.push('a');
        }
        s.push('🚀'); // 4 bytes: 126..130
        s.push_str(";base64,AAAA");
        assert!(!s.is_char_boundary(128));
        // Must NOT panic (returns Err because `;base64,` is past byte 128 and payload isn't valid base64).
        assert!(decode_mcp_attachment(Some(&Value::String(s)), None, "").is_err());

        // Also test valid data URI where multi-byte UTF-8 appears in the base64 payload right across byte 128.
        let png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR";
        let b64 = B64_STANDARD.encode(png_bytes);
        let mut s2 = format!("data:image/png;base64,{b64}");
        while s2.len() < 127 {
            s2.push(' ');
        }
        s2.push('é'); // 2 bytes straddling 127..129
        assert!(!s2.is_char_boundary(128));
        // Must NOT panic even when base64 decoding rejects the non-base64 char.
        assert!(decode_mcp_attachment(Some(&Value::String(s2)), None, "").is_err());
    }
}
