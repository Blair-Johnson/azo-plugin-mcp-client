# azo-plugin-mcp-client

Userspace Agent Zoo plugin for configured stdio or Streamable HTTP MCP servers. Discovery fills a local catalog. By default, endpoints are exposed through a frozen proxy tool surface (`mcp_status`, `mcp_list_tools`, `mcp_tool_schema`, `mcp_call_tool`) that never mutates `state.tool_schemas` mid-session, keeping provider prompt-cache prefixes stable. No native provider tool-search feature is required.

## Install and configure

```bash
azo-plugin install /path/to/azo-plugin-mcp-client
```

Installation initializes `<state-home>/plugin-configs/azo-plugin-mcp-client/mcp_servers.json` only if missing. The default state home is `~/.local/share/agent-zoo`; `AGENT_ZOO_HOME` and then `AGENT_ZOO_STATE_ROOT` override it. `AGENT_ZOO_INSTALL_ROOT` is not a state/config root. Set `AZO_MCP_CONFIG` to select a specific config file. Both `mcpServers` and `servers` config keys are supported. Normal uninstall preserves config; `--purge-config` removes it. Run `/reload` after installation to rebuild the plugin pipeline.

Remote Streamable HTTP servers use `type: "http"`, a complete `url`, and optional HTTP `headers`. Header values support environment-variable expansion; TLS verification is enabled by default and private roots can be supplied with `ca_file`. `verify_ssl: false` is an explicit insecure escape hatch for controlled environments; keep credentials out of committed config files.

```json
{
  "mcpServers": {
    "fetch": {
      "type": "http",
      "url": "https://example.test/mcp",
      "headers": {"Authorization": "Bearer $MCP_TOKEN"}
    }
  }
}
```

The config also accepts optional top-level `schema_mode` (`"proxy"` default, `"native"` opt-in; exposed in `/config` as `mcp.schema_mode`) and `discovery_interval_seconds` (default 120, `0` disables periodic re-polling, otherwise clamped 10–3600; exposed in `/config` as `mcp.discovery_interval_seconds`).

## Search, schema, invoke (proxy mode, default)

```python
mcp_list_tools(query="inspect", server="rea")
mcp_tool_schema(tools=["mcp_rea_inspect_binary"])  # optional: full input schemas
mcp_call_tool(tool="mcp_rea_inspect_binary", args={"path": "/repo/app.py"})
```

A fresh session exposes only `mcp_status`, `mcp_list_tools`, `mcp_tool_schema`, and `mcp_call_tool`, and none of these calls mutates `state.tool_schemas`. On the first MCP tool call of any kind (`mcp_status`, `mcp_list_tools`, `mcp_tool_schema`, `mcp_call_tool`, or `mcp_enable_tool`), lazy server discovery runs automatically and background discovery polling starts once initialized (re-reading config and re-listing enabled servers every `discovery_interval_seconds`, emitting catalog updates only when tools drift). If initialization or tool execution completes within the tool batch deadline, the result returns immediately in the same turn; if it exceeds the deadline, the operation detaches into the background (like `terminal_run`), executes the requested tool automatically once initialization completes, and notifies the agent via an interrupt with the result and any binary attachments.

`mcp_tool_schema(tools: list[str])` prints full input schemas for selected endpoints and records them in durable session state (`schema_dumps`, keyed by entry index and schema hash). `mcp_call_tool(tool, args=None, server=None)` resolves an exact virtual name or bare tool name (with optional `server`), validates `args` against the cached JSON schema before dispatch, and on mismatch returns a diagnosis-first error plus the expected schema—at most once per visible, unchanged context (automatically re-dumping after compaction, `/forget`, or server-side schema drift). Binary MCP tool results (`image`, `audio`, and embedded binary `resource` blocks of any concrete MIME type) are decoded into Agent Zoo's `AttachmentStore` and linked to the tool result or interrupt message for native multimodal rendering rather than dumped as raw base64.

## Native mode (opt-in)

Set `"schema_mode": "native"` in the MCP config file (or pass `schema_mode="native"` to `mcp_client_feature`) to restore `mcp_enable_tool`. A fresh native-mode session exposes `mcp_status`, `mcp_list_tools`, and `mcp_enable_tool`. `mcp_enable_tool(tool: list[str])` is additive, atomic, idempotent, and persisted per session; note that publishing endpoint schemas mutates `state.tool_schemas` mid-session and invalidates provider prompt-cache prefixes. Switching a session from native to proxy mode strips leftover owned endpoints.

## Protocol support

The stdio client supports MCP `2026-07-28` with per-request metadata and `server/discover`, plus validated legacy initialization for older servers. Streamable HTTP uses the same protocol negotiation and tool catalog, with JSON or Server-Sent Event responses, configured headers, session IDs, and protocol-version headers. Legacy SSE transport is not implemented. See `docs/protocol.md` for the verified compatibility rules and intentionally unsupported optional features.
## Development checks

Tests use standard-library `unittest`, fake clients/servers, and the host's `agent_utils`. Run them from an Agent Zoo Pixi environment that provides the plugin runtime:

```bash
pixi run --manifest-path /path/to/agent-zoo/pixi.toml -e agent-zoo-plugins python -m unittest discover -s tests -v
```

The plugin does not implement a general-purpose tool-search system or rely on embeddings. Explicitly enabling a large set can still produce a large model request; enable only the endpoints needed for the task.

## `/config` settings

Global MCP settings expose **Tool schema mode** (`mcp.schema_mode`, `"proxy"` or `"native"`, reload to apply) and **Discovery interval (seconds)** (`mcp.discovery_interval_seconds`, `0` = disabled or integer `10`–`3600`, live). Each configured server exposes **Enabled** (boolean) and **Timeout (seconds)** (integer `1`–`600`, live). Live changes apply without connecting to a server on their own. Reload after adding/removing servers or changing `schema_mode` to rebuild the pipeline and settings catalog. Disabled servers remain editable.

Edits use the same `AZO_MCP_CONFIG` / state-home / development-fallback path as the runtime, preserve unrelated server and document fields and file permissions, and atomically merge and replace the file via read-modify-write `StoreUpdate`. JSON/JSONC and YAML are supported; serialization may remove comments and change formatting. Invalid/unreadable files fail safely. Fractional-second or out-of-range configured durations are shown as errors, never rounded.

Commands, arguments, environment, credentials, URLs, paths, prefixes, prompts, and arbitrary nested data are intentionally not exposed. An unreadable document has a read-only diagnostic row until repaired and reloaded. No servers means no per-server rows; the global schema-mode and discovery-interval rows remain whenever the document is readable.
