"""Userspace MCP client addon for agent-zoo (Sans-I/O event-driven architecture).

This plugin discovers MCP tools into a searchable catalog via deferred
background polling (started once an MCP tool is used, with ``mcp_list_tools`` as a
bounded lazy fallback). By default it exposes
a frozen proxy tool surface (``mcp_status``, ``mcp_list_tools``, ``mcp_tool_schema``,
``mcp_call_tool``) that never mutates ``state.tool_schemas`` mid-session, keeping
provider prompt-cache prefixes stable. Setting ``"schema_mode": "native"`` in
the MCP config restores explicit ``mcp_enable_tool`` schema publication.

Architecture:
- Pure Sans-I/O pipeline layer:
  * Typed ``MCP*Request`` IO requests (subclasses of ``IoRequest``) and
    ``MCPCatalogUpdated`` event (subclass of ``Event``).
  * Management ``Tool`` subclasses (``mcp_status``, ``mcp_list_tools``, plus
    ``mcp_tool_schema``/``mcp_call_tool`` in proxy mode or ``mcp_enable_tool`` in
    native mode) that yield ``MCP*Request``s or mutate session state purely
    without performing OS/network/subprocess IO.
  * ``MCPVirtualToolRouter`` component (native mode only, ordered after
    ``Tool``, before ``UnknownToolFallback``) routing enabled virtual ``mcp_*``
    endpoint calls via ``MCPCallToolRequest``.
  * ``MCPToolSchemaPublisher`` component (ordered after ``SchemaPublisher``)
    publishing explicitly enabled virtual MCP schemas in native mode or
    stripping owned endpoints in proxy mode.
- External IO runtime layer:
  * ``MCPClientDriver`` (subclass of ``agent_zoo.durability.ThreadPoolDriver``),
    contributed via ``Feature(..., drivers=[...])``, owning ``MCPClientRegistry``,
    ``StdioMCPClient``, ``StreamableHTTPMCPClient``, config loading, background
    discovery threads, and clean shutdown on ``close()``.

Configuration defaults to the installed user config at
``plugin-configs/azo-plugin-mcp-client/mcp_servers.json`` with the plugin source
config as a development fallback, and can be overridden with ``AZO_MCP_CONFIG``.
Both the common MCP ``mcpServers`` shape and a ``servers`` alias are accepted:

{
  "mcpServers": {
    "filesystem": {
      "command": "npx",
      "args": ["-y", "@modelcontextprotocol/server-filesystem", "/tmp"]
    }
  }
}

The implementation intentionally uses only the Python standard library at
runtime. YAML configs are supported opportunistically when PyYAML is already
installed by agent-zoo, but JSON configs require no optional imports.
"""

import base64
import binascii
from collections import deque
from collections.abc import Callable, Iterable
import copy
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import hashlib
import json
import logging
import math
import mimetypes
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import threading
import time
from typing import Any

from agent_utils.core.events import (
    Event,
    IoCompleted,
    IoFailed,
    IoInterrupted,
    IoLost,
    ReadinessReady,
    RenderRequested,
    RunToolCall,
    SessionRestored,
    ToolCallFinished,
    TurnSettled,
)
from agent_utils.core.io import IoRequest
from agent_utils.core.pipeline import EmitFn, Feature
from agent_utils.core.state import DurableSpec, State, ToolCall
from agent_utils.core.tool import Tool
from agent_utils.features.core import SchemaPublisher, UnknownToolFallback
from agent_utils.features.interrupts import InterruptDelivery, InterruptQueued
from agent_zoo.durability import (
    PluginConfigBox,
    PluginConfigStore,
    PluginStorage,
    ThreadPoolDriver,
)
from agent_zoo.features.settings import Setting, SettingError

log = logging.getLogger("agent_zoo_user_plugin.mcp_client")

_PLUGIN_NAME = "azo-plugin-mcp-client"
_PLUGIN_ROOT = Path(__file__).resolve().parents[1]
_CONFIG_ENV = "AZO_MCP_CONFIG"
_MODERN_PROTOCOL_VERSIONS = ("2026-07-28",)
_LEGACY_PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
_DEFAULT_PROTOCOL_VERSIONS = _MODERN_PROTOCOL_VERSIONS + _LEGACY_PROTOCOL_VERSIONS
_PROTOCOL_VERSION_META = "io.modelcontextprotocol/protocolVersion"
_CLIENT_INFO_META = "io.modelcontextprotocol/clientInfo"
_CLIENT_CAPABILITIES_META = "io.modelcontextprotocol/clientCapabilities"
_SERVER_INFO_META = "io.modelcontextprotocol/serverInfo"
_CLIENT_INFO = {"name": "agent-zoo-userspace-mcp-client", "version": "0.2.0"}
_UNSUPPORTED_PROTOCOL_VERSION = -32022
_MODERN_ERROR_CODES = frozenset({-32020, -32021, _UNSUPPORTED_PROTOCOL_VERSION})
_DEFAULT_TIMEOUT_SECONDS = 15.0
_MAX_SERVER_TIMEOUT_SECONDS = 600.0
_HTTP_TRANSPORT_NAMES = frozenset({"http", "streamable-http", "streamable_http"})
_STDIO_TRANSPORT_NAMES = frozenset({"stdio", ""})
_CONFIG_POLL_SECONDS = 2.0
_DISCOVERY_RETRY_SECONDS = 60.0
_DEFAULT_DISCOVERY_POLL_SECONDS = 120.0
_MIN_DISCOVERY_POLL_SECONDS = 10.0
_MAX_DISCOVERY_POLL_SECONDS = 3600.0
_MAX_VALIDATION_SCHEMA_CHARS = 200_000
_MAX_DUMP_SCHEMA_CHARS = 20_000
_MAX_FUNCTION_NAME = 64
_RESERVED_CONTROL_NAMES = frozenset({
    "mcp_status",
    "mcp_list_tools",
    "mcp_enable_tool",
    "mcp_tool_schema",
    "mcp_call_tool",
    "mcp_virtual_tool_router",
})


class MCPError(RuntimeError):
    """Raised when an MCP server returns an error or violates the protocol."""


class MCPTimeoutError(MCPError):
    """A request expired without a response (distinct from transport failure)."""


class MCPRPCError(MCPError):
    """A well-formed peer error, preserving fields for version negotiation."""

    def __init__(self, method: str, server: str, code: int, message: str, data: Any = None):
        self.code = code
        self.message = message
        self.data = data
        suffix = f" data={_json_dump(data)}" if data is not None else ""
        super().__init__(f"{method} failed on {server}: [{code}] {message}{suffix}")


class MCPServerConfig:
    """Normalized configuration for a stdio or Streamable HTTP MCP server."""

    def __init__(
        self,
        *,
        name: str,
        transport: str = "stdio",
        command: str | None = None,
        args: tuple[str, ...] = (),
        env: dict[str, str] | None = None,
        cwd: str | None = None,
        url: str | None = None,
        headers: dict[str, str] | None = None,
        verify_ssl: bool = True,
        ca_file: str | None = None,
        enabled: bool = True,
        timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS,
        tool_prefix: str | None = None,
    ):
        self.name = name
        self.transport = transport
        self.command = command
        self.args = tuple(args)
        self.env = dict(env or {})
        self.cwd = cwd
        self.url = url
        self.headers = dict(headers or {})
        self.verify_ssl = bool(verify_ssl)
        self.ca_file = ca_file
        self.enabled = bool(enabled)
        self.timeout_seconds = float(timeout_seconds)
        self.tool_prefix = tool_prefix

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, MCPServerConfig):
            return False
        return self.as_tuple() == other.as_tuple()

    def as_tuple(self):
        return (
            self.name,
            self.transport,
            self.command,
            self.args,
            tuple(sorted(self.env.items())),
            self.cwd,
            self.url,
            tuple(sorted(self.headers.items())),
            self.verify_ssl,
            self.ca_file,
            self.enabled,
            self.timeout_seconds,
            self.tool_prefix,
        )


class MCPVirtualTool:
    """Mapping from a published virtual tool name to a real MCP tool."""

    def __init__(
        self,
        *,
        virtual_name: str,
        server_name: str,
        tool_name: str,
        schema: dict[str, Any],
        description: str,
    ):
        self.virtual_name = virtual_name
        self.server_name = server_name
        self.tool_name = tool_name
        self.schema = schema
        self.description = description

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, MCPVirtualTool):
            return NotImplemented
        return (
            self.virtual_name == other.virtual_name
            and self.server_name == other.server_name
            and self.tool_name == other.tool_name
            and self.schema == other.schema
            and self.description == other.description
        )


def _json_dump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True)


def _compact_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _strip_json_line_comments(text: str) -> str:
    """Remove // comments outside JSON strings, allowing JSONC-style config."""
    lines: list[str] = []
    for line in text.splitlines():
        in_string = False
        escaped = False
        cut_at: int | None = None
        for idx, char in enumerate(line):
            if escaped:
                escaped = False
                continue
            if char == "\\" and in_string:
                escaped = True
                continue
            if char == '"':
                in_string = not in_string
                continue
            if not in_string and char == "/" and idx + 1 < len(line) and line[idx + 1] == "/":
                cut_at = idx
                break
        lines.append(line[:cut_at].rstrip() if cut_at is not None else line)
    return "\n".join(lines)


def _clean_token(value: str) -> str:
    token = re.sub(r"[^A-Za-z0-9_-]+", "_", str(value or "").strip())
    token = re.sub(r"_+", "_", token).strip("_").lower()
    if not token:
        token = "tool"
    if token[0].isdigit():
        token = f"_{token}"
    return token


def _shorten_tool_name(name: str) -> str:
    if len(name) <= _MAX_FUNCTION_NAME:
        return name
    digest = hashlib.sha1(name.encode("utf-8")).hexdigest()[:8]
    keep = _MAX_FUNCTION_NAME - len(digest) - 1
    return f"{name[:keep].rstrip('_-')}_{digest}"


def _user_config_dir() -> Path:
    return PluginStorage(_PLUGIN_NAME).config_dir


def _default_config_path() -> Path:
    env_path = os.environ.get(_CONFIG_ENV, "").strip()
    if env_path:
        return Path(env_path).expanduser()
    for root in (_user_config_dir(), _PLUGIN_ROOT):
        for name in ("mcp_servers.json", "mcp_servers.yaml", "mcp_servers.yml"):
            candidate = root / name
            if candidate.exists():
                return candidate
    return _user_config_dir() / "mcp_servers.json"


def _load_config_document(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    text = path.read_text(encoding="utf-8")
    if path.suffix.lower() in {".yaml", ".yml"}:
        try:
            import yaml  # type: ignore
        except Exception as exc:  # pragma: no cover - depends on local env
            raise MCPError(
                f"YAML config {path} requires PyYAML; use JSON or install PyYAML."
            ) from exc
        loaded = yaml.safe_load(text) or {}
    else:
        loaded = json.loads(_strip_json_line_comments(text) or "{}")
    if not isinstance(loaded, dict):
        raise MCPError(f"MCP config {path} must contain a JSON/YAML object.")
    return loaded


def _expand_env_map(raw: Any) -> dict[str, str]:
    if not isinstance(raw, dict):
        return {}
    env: dict[str, str] = {}
    for key, value in raw.items():
        if value is None:
            continue
        env[str(key)] = os.path.expandvars(str(value))
    return env


def _expand_header_map(raw: Any) -> dict[str, str]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise MCPError("server headers must be an object")
    headers: dict[str, str] = {}
    for raw_name, raw_value in raw.items():
        name = str(raw_name).strip()
        if not name or "\r" in name or "\n" in name:
            raise MCPError("server header names must be non-empty and cannot contain newlines")
        if raw_value is None:
            continue
        value = os.path.expandvars(str(raw_value))
        if "\r" in value or "\n" in value:
            raise MCPError(f"server header {name!r} cannot contain newlines")
        headers[name] = value
    return headers


def _normalize_http_url(raw_url: Any) -> str:
    from urllib.parse import urlparse

    url = os.path.expandvars(str(raw_url or "").strip())
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise MCPError("HTTP MCP server url must be an absolute http(s) URL")
    return url


def _normalize_command(raw_command: Any, raw_args: Any) -> tuple[str, tuple[str, ...]]:
    if isinstance(raw_command, (list, tuple)):
        parts = [str(part) for part in raw_command if str(part)]
        if not parts:
            raise MCPError("server command list is empty")
        command, embedded_args = parts[0], parts[1:]
    else:
        command_text = str(raw_command or "").strip()
        if not command_text:
            raise MCPError("server command is required")
        split = shlex.split(command_text)
        command, embedded_args = (split[0], split[1:]) if split else (command_text, [])

    args: list[str] = list(embedded_args)
    if isinstance(raw_args, (list, tuple)):
        args.extend(str(arg) for arg in raw_args)
    elif isinstance(raw_args, str) and raw_args.strip():
        args.extend(shlex.split(raw_args))
    elif raw_args not in (None, ""):
        raise MCPError("server args must be a list or string")
    return command, tuple(args)


def _normalize_config(raw: dict[str, Any]) -> dict[str, MCPServerConfig]:
    raw_servers = raw.get("mcpServers", raw.get("servers", {}))
    if raw_servers is None:
        raw_servers = {}
    if not isinstance(raw_servers, dict):
        raise MCPError("MCP config must contain an object at mcpServers or servers.")

    servers: dict[str, MCPServerConfig] = {}
    for raw_name, raw_entry in raw_servers.items():
        name = _clean_token(str(raw_name))
        if not isinstance(raw_entry, dict):
            log.warning("Ignoring MCP server %s because its config is not an object", raw_name)
            continue
        try:
            raw_transport = raw_entry.get("type", raw_entry.get("transport", ""))
            transport_name = str(raw_transport or "").strip().lower()
            if not transport_name and raw_entry.get("url") is not None and raw_entry.get("command") is None:
                transport_name = "http"
            if transport_name in _HTTP_TRANSPORT_NAMES:
                transport = "http"
                command = None
                args: tuple[str, ...] = ()
                url = _normalize_http_url(raw_entry.get("url"))
                headers = _expand_header_map(raw_entry.get("headers"))
                verify_ssl = raw_entry.get("verify_ssl", raw_entry.get("tls_verify", True))
                if type(verify_ssl) is not bool:
                    raise MCPError("HTTP verify_ssl must be a boolean")
                raw_ca_file = raw_entry.get("ca_file", raw_entry.get("tls_ca_file"))
                ca_file = None
                if raw_ca_file not in (None, ""):
                    ca_file = str(Path(os.path.expandvars(str(raw_ca_file))).expanduser())
                if not verify_ssl and ca_file:
                    raise MCPError("HTTP ca_file cannot be combined with verify_ssl=false")
            elif transport_name in _STDIO_TRANSPORT_NAMES:
                transport = "stdio"
                command, args = _normalize_command(raw_entry.get("command"), raw_entry.get("args"))
                url = None
                headers = {}
                verify_ssl = True
                ca_file = None
            elif transport_name == "sse":
                raise MCPError('legacy SSE MCP transport is not supported; use Streamable HTTP (type="http")')
            else:
                raise MCPError(f"unsupported MCP transport {raw_transport!r}")
            cwd = raw_entry.get("cwd")
            if cwd is not None:
                cwd = str(Path(str(cwd)).expanduser())
            timeout = float(raw_entry.get("timeout_seconds", raw_entry.get("timeout", _DEFAULT_TIMEOUT_SECONDS)))
            servers[name] = MCPServerConfig(
                name=name,
                transport=transport,
                command=command,
                args=args,
                env=_expand_env_map(raw_entry.get("env")),
                cwd=cwd,
                url=url,
                headers=headers,
                verify_ssl=verify_ssl,
                ca_file=ca_file,
                enabled=raw_entry.get("enabled", True) is not False,
                timeout_seconds=min(_MAX_SERVER_TIMEOUT_SECONDS, max(1.0, timeout)),
                tool_prefix=str(raw_entry.get("tool_prefix") or raw_entry.get("prefix") or "").strip() or None,
            )
        except Exception as exc:
            log.warning("Ignoring invalid MCP server config for %s: %s", raw_name, exc)
    return servers


# ---------------------------------------------------------------------------
# External IO transport clients (owned exclusively by MCPClientDriver)
# ---------------------------------------------------------------------------

class StdioMCPClient:
    """Synchronous stdio client for modern and initialization-based MCP."""

    def __init__(self, config: MCPServerConfig):
        self.config = config
        self.process: subprocess.Popen[str] | None = None
        self._owner_pid: int | None = os.getpid()
        self._next_id = 1
        self._lifecycle_lock = threading.RLock()
        self._write_lock = threading.Lock()
        self._responses: dict[int, dict[str, Any]] = {}
        self._pending: set[int] = set()
        self._condition = threading.Condition()
        self._stdout_thread: threading.Thread | None = None
        self._stderr_thread: threading.Thread | None = None
        self._stdout_closed = False
        self._stderr_tail: deque[str] = deque(maxlen=40)
        self._initialized = False
        self._modern_confirmed = False
        self.protocol_version: str | None = None
        self.protocol_era: str | None = None
        self.server_info: dict[str, Any] = {}
        self.server_capabilities: dict[str, Any] = {}
        self.server_instructions: str | None = None
        self.supported_versions: list[str] = []
        # Diagnostic snapshot only, not a reusable TTL/authorization cache.
        self.discovery_result: dict[str, Any] | None = None
        self.tools_dirty = True
        self.last_error: str | None = None

    def is_running(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def start(self) -> None:
        with self._lifecycle_lock:
            if self.is_running() and self._initialized and not self._stdout_closed:
                return
            self.close()
            self._stderr_tail.clear()
            env = os.environ.copy()
            env.update(self.config.env)
            argv = [self.config.command, *self.config.args]
            try:
                proc = subprocess.Popen(
                    argv,
                    cwd=self.config.cwd or None,
                    env=env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    bufsize=1,
                    start_new_session=True,
                )
            except Exception as exc:
                self.last_error = f"failed to start MCP server {self.config.name}: {exc}"
                raise MCPError(self.last_error) from exc
            self.process = proc
            self._owner_pid = os.getpid()
            self._stdout_closed = False
            self._stdout_thread = threading.Thread(
                target=self._stdout_loop,
                args=(proc,),
                name=f"mcp-stdout-{self.config.name}",
                daemon=True,
            )
            self._stderr_thread = threading.Thread(
                target=self._stderr_loop,
                args=(proc,),
                name=f"mcp-stderr-{self.config.name}",
                daemon=True,
            )
            try:
                self._stdout_thread.start()
                self._stderr_thread.start()
                self._initialize()
            except Exception as exc:
                self.last_error = str(exc)
                self.close()
                raise

    @staticmethod
    def _signal_process_group(proc: subprocess.Popen[str], sig: int) -> None:
        """Signal the spawned process group so wrapper descendants (npx/uvx) terminate too."""
        if proc.poll() is not None:
            return
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            pass
        except OSError:
            if proc.poll() is None:
                try:
                    if sig == signal.SIGKILL:
                        proc.kill()
                    else:
                        proc.terminate()
                except OSError:
                    pass

    def close(self) -> None:
        with self._lifecycle_lock:
            proc = self.process
            owner_pid = self._owner_pid
            self.process = None
            self._initialized = False
            self._modern_confirmed = False
            self.protocol_version = None
            self.protocol_era = None
            self.server_info = {}
            self.server_capabilities = {}
            self.server_instructions = None
            self.supported_versions = []
            self.discovery_result = None
            self.tools_dirty = True
            with self._condition:
                self._responses.clear()
                self._pending.clear()
                self._condition.notify_all()
            if proc is None:
                return
            # Fork safety: a forked child must never signal or close its parent's MCP process.
            if owner_pid is not None and os.getpid() != owner_pid:
                self._stdout_thread = self._stderr_thread = None
                return
            # EOF is the portable shutdown signal; then escalate to the process group and reap.
            try:
                with self._write_lock:
                    if proc.stdin is not None:
                        proc.stdin.close()
                try:
                    proc.wait(timeout=0.25)
                except subprocess.TimeoutExpired:
                    self._signal_process_group(proc, signal.SIGTERM)
                    try:
                        proc.wait(timeout=0.5)
                    except subprocess.TimeoutExpired:
                        self._signal_process_group(proc, signal.SIGKILL)
                        proc.wait(timeout=1.0)
            except (OSError, ValueError, subprocess.TimeoutExpired):
                if proc.poll() is None:
                    try:
                        self._signal_process_group(proc, signal.SIGKILL)
                        proc.wait(timeout=1.0)
                    except (OSError, subprocess.TimeoutExpired):
                        pass
            for thread in (self._stdout_thread, self._stderr_thread):
                if thread is not None and thread.ident is not None and thread is not threading.current_thread():
                    thread.join(timeout=0.25)
            # Don't block closing a pipe still held by a descendant process.
            for stream, thread in ((proc.stdout, self._stdout_thread), (proc.stderr, self._stderr_thread)):
                if stream is not None and (thread is None or not thread.is_alive()):
                    stream.close()
            self._stdout_thread = self._stderr_thread = None

    def _stdout_loop(self, proc: subprocess.Popen[str]) -> None:
        try:
            if proc.stdout is None:
                return
            for line in proc.stdout:
                if proc is not self.process:
                    break
                text = line.strip()
                if not text:
                    continue
                try:
                    message = json.loads(text)
                except ValueError:
                    log.warning("Ignoring non-JSON line from MCP server %s: %r", self.config.name, text[:200])
                    continue
                self._handle_message(message, proc)
        except (OSError, ValueError, MCPError):
            log.debug("MCP stdout reader stopped for %s", self.config.name, exc_info=True)
        finally:
            with self._condition:
                if proc is self.process:
                    self._stdout_closed = True
                self._condition.notify_all()

    def _stderr_loop(self, proc: subprocess.Popen[str]) -> None:
        try:
            if proc.stderr is not None:
                for line in proc.stderr:
                    if proc is not self.process:
                        break
                    if line.rstrip():
                        self._stderr_tail.append(line.rstrip())
        except (OSError, ValueError):
            pass

    def _handle_message(self, message: Any, proc: subprocess.Popen[str] | None = None) -> None:
        if proc is not None and proc is not self.process:
            return
        if not isinstance(message, dict):
            return
        if "id" in message and ("result" in message or "error" in message):
            request_id = message["id"]
            # JSON-RPC string IDs are distinct from numbers; bool is not an ID.
            if type(request_id) is not int:
                return
            with self._condition:
                if request_id in self._pending:
                    self._responses[request_id] = message
                    self._condition.notify_all()
            return
        method = message.get("method")
        if "id" in message and method:
            # Modern stdio forbids server requests/client responses altogether.
            if self.protocol_era != "legacy":
                log.warning("Ignoring server request on modern MCP connection %s", self.config.name)
                return
            if method == "ping":
                response = {"result": {}}
            else:
                response = {"error": {"code": -32601, "message": "Unsupported client method"}}
            self._send_raw({"jsonrpc": "2.0", "id": message["id"], **response}, proc=proc)
        elif method == "notifications/tools/list_changed" and self.protocol_era == "legacy":
            self.tools_dirty = True

    def _send_raw(self, message: dict[str, Any], *, proc: subprocess.Popen[str] | None = None) -> None:
        proc = proc if proc is not None else self.process
        with self._write_lock:
            if proc is None or proc is not self.process or proc.stdin is None or proc.poll() is not None:
                raise MCPError(f"MCP server {self.config.name} is not running")
            try:
                proc.stdin.write(_compact_json(message) + "\n")
                proc.stdin.flush()
            except (OSError, ValueError) as exc:
                raise MCPError(f"write failed for MCP server {self.config.name}: {exc}") from exc

    def _request(self, method: str, params: dict[str, Any] | None = None, timeout: float | None = None) -> dict[str, Any]:
        # A recognized modern error pins the era, even if retrying later fails.
        attempted: set[str | None] = set()
        deadline = time.monotonic() + (self.config.timeout_seconds if timeout is None else timeout)
        while True:
            attempted.add(self.protocol_version)
            try:
                return self._request_once(method, params, max(0.0, deadline - time.monotonic()))
            except MCPRPCError as exc:
                if self.protocol_era != "modern" or exc.code not in _MODERN_ERROR_CODES:
                    raise
                self._modern_confirmed = True
                if exc.code != _UNSUPPORTED_PROTOCOL_VERSION:
                    raise
                data = exc.data
                if not isinstance(data, dict) or not isinstance(data.get("requested"), str):
                    raise MCPError("Malformed UnsupportedProtocolVersion error data") from exc
                version = self._select_modern_version(data.get("supported"))
                if version in attempted:
                    raise MCPError(f"MCP server {self.config.name} rejected mutually supported version {version}") from exc
                self.protocol_version = version

    def _request_once(self, method: str, params: dict[str, Any] | None, timeout: float) -> dict[str, Any]:
        proc = self.process
        if proc is None or proc.poll() is not None:
            raise MCPError(f"MCP server {self.config.name} is not running")
        with self._condition:
            request_id = self._next_id
            self._next_id += 1
        message: dict[str, Any] = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if self.protocol_era == "modern":
            request_params = dict(params or {})
            meta = dict(request_params.get("_meta") or {})
            meta.update({
                _PROTOCOL_VERSION_META: self.protocol_version,
                _CLIENT_INFO_META: dict(_CLIENT_INFO),
                _CLIENT_CAPABILITIES_META: {},
            })
            request_params["_meta"] = meta
            message["params"] = request_params
        elif params is not None:
            message["params"] = params
        deadline = time.monotonic() + timeout
        with self._condition:
            self._pending.add(request_id)
        try:
            self._send_raw(message, proc=proc)
            with self._condition:
                while True:
                    response = self._responses.pop(request_id, None)
                    if response is not None:
                        break
                    if proc is not self.process or proc.poll() is not None or self._stdout_closed:
                        raise MCPError(f"MCP server {self.config.name} closed while waiting for {method}")
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise MCPTimeoutError(f"timed out waiting for {method} from MCP server {self.config.name}")
                    self._condition.wait(timeout=min(0.25, remaining))
        except MCPTimeoutError:
            # Legacy initialize cannot be cancelled. Every other request can.
            if method != "initialize":
                try:
                    self._send_raw(
                        {
                            "jsonrpc": "2.0",
                            "method": "notifications/cancelled",
                            "params": {"requestId": request_id, "reason": "Request timed out"},
                        },
                        proc=proc,
                    )
                except MCPError:
                    pass
            raise
        finally:
            with self._condition:
                self._pending.discard(request_id)
                self._responses.pop(request_id, None)
        if response.get("jsonrpc") != "2.0" or ("result" in response) == ("error" in response):
            raise MCPError(f"Malformed JSON-RPC response to {method} on {self.config.name}")
        if "error" in response:
            error = response["error"]
            if not isinstance(error, dict) or type(error.get("code")) is not int or not isinstance(error.get("message"), str):
                raise MCPError(f"Malformed JSON-RPC error from {self.config.name}")
            raise MCPRPCError(method, self.config.name, error["code"], error["message"], error.get("data"))
        result = response.get("result")
        if not isinstance(result, dict):
            raise MCPError(f"{method} on {self.config.name} returned a non-object result")
        if self.protocol_era == "modern":
            result_type = result.get("resultType", "complete")
            if result_type != "complete":
                raise MCPError(f"{method} returned unsupported resultType {result_type!r}; no optional client capabilities are enabled")
            meta = result.get("_meta", {})
            if not isinstance(meta, dict):
                raise MCPError(f"{method} returned malformed result metadata")
            info = meta.get(_SERVER_INFO_META)
            if info is not None:
                self.server_info = self._validate_server_info(info)
        return result

    def _notify(self, method: str, params: dict[str, Any] | None = None) -> None:
        message: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            message["params"] = params
        self._send_raw(message)

    def _select_modern_version(self, versions: Any) -> str:
        if not isinstance(versions, list) or not versions or not all(isinstance(v, str) for v in versions):
            raise MCPError("MCP server returned missing or invalid supported versions")
        for version in _MODERN_PROTOCOL_VERSIONS:
            if version in versions:
                self.supported_versions = list(versions)
                return version
        raise MCPError(f"No mutually supported modern MCP version for {self.config.name}: {versions!r}")

    @staticmethod
    def _validate_server_info(info: Any) -> dict[str, Any]:
        if not isinstance(info, dict) or not all(isinstance(info.get(key), str) for key in ("name", "version")):
            raise MCPError("MCP server returned missing or invalid serverInfo")
        return dict(info)

    def _retain_server_details(self, result: dict[str, Any]) -> None:
        capabilities = result.get("capabilities")
        if not isinstance(capabilities, dict):
            raise MCPError("MCP server returned missing or invalid capabilities")
        instructions = result.get("instructions")
        if instructions is not None and not isinstance(instructions, str):
            raise MCPError("MCP server returned invalid instructions")
        self.server_capabilities = dict(capabilities)
        self.server_instructions = instructions

    def _initialize(self) -> None:
        self.protocol_era = "modern"
        self.protocol_version = _MODERN_PROTOCOL_VERSIONS[0]
        try:
            result = self._request("server/discover")
        except (MCPRPCError, MCPTimeoutError):
            if self._modern_confirmed:
                raise
            # All non-modern RPC errors and probe silence permit legacy fallback,
            # not just -32601. Transport failures/malformed success do not.
            self.protocol_era = "legacy"
            self.protocol_version = None
            result = self._request(
                "initialize",
                {
                    "protocolVersion": _LEGACY_PROTOCOL_VERSIONS[0],
                    "capabilities": {},
                    "clientInfo": dict(_CLIENT_INFO),
                },
            )
            version = result.get("protocolVersion")
            if version not in _LEGACY_PROTOCOL_VERSIONS:
                raise MCPError(f"MCP server {self.config.name} selected unsupported legacy version {version!r}")
            self.protocol_version = version
            self.server_info = self._validate_server_info(result.get("serverInfo"))
            self._retain_server_details(result)
            self._notify("notifications/initialized")
        else:
            self._modern_confirmed = True
            self.protocol_version = self._select_modern_version(result.get("supportedVersions"))
            self._retain_server_details(result)
            self.discovery_result = dict(result)
        self._initialized = True
        self.tools_dirty = True
        self.last_error = None

    def list_tools(self) -> list[dict[str, Any]]:
        self.start()
        if self.protocol_era == "legacy" and "tools" not in self.server_capabilities:
            self.tools_dirty = False
            return []
        tools: list[dict[str, Any]] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()
        while True:
            params = {"cursor": cursor} if cursor else None
            result = self._request("tools/list", params=params)
            batch = result.get("tools", [])
            if not isinstance(batch, list):
                raise MCPError(f"tools/list on {self.config.name} returned non-list tools")
            tools.extend(tool for tool in batch if isinstance(tool, dict))
            next_cursor = result.get("nextCursor")
            if not next_cursor:
                break
            if not isinstance(next_cursor, str) or next_cursor in seen_cursors:
                raise MCPError(f"tools/list on {self.config.name} returned an invalid or repeated cursor")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        self.tools_dirty = False
        self.last_error = None
        return tools

    def call_tool(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        self.start()
        if self.protocol_era == "legacy" and "tools" not in self.server_capabilities:
            raise MCPError(f"MCP server {self.config.name} does not advertise tools")
        result = self._request(
            "tools/call",
            {"name": tool_name, "arguments": arguments or {}},
            timeout=self.config.timeout_seconds,
        )
        self.last_error = None
        return result

    def stderr_tail(self) -> str:
        return "\n".join(self._stderr_tail)

    def status(self) -> dict[str, Any]:
        proc = self.process
        return {
            "running": bool(proc is not None and proc.poll() is None),
            "pid": proc.pid if proc is not None and proc.poll() is None else None,
            "protocol_version": self.protocol_version,
            "protocol_era": self.protocol_era,
            "server_info": dict(self.server_info),
            "server_capabilities": dict(self.server_capabilities),
            "server_instructions": self.server_instructions,
            "supported_versions": list(self.supported_versions),
            "tools_dirty": self.tools_dirty,
            "last_error": self.last_error,
            "stderr_tail": self.stderr_tail(),
        }


class StreamableHTTPMCPClient(StdioMCPClient):
    """MCP client for the Streamable HTTP transport.

    The protocol, version negotiation, pagination, and result validation are
    inherited from the stdio client.  Only the wire/lifecycle operations are
    transport-specific here, which keeps the existing stdio behavior intact.
    """

    def __init__(self, config: MCPServerConfig):
        if config.transport != "http":
            raise MCPError(f"HTTP client received {config.transport!r} configuration")
        super().__init__(config)
        self._session_id: str | None = None
        self._http_lock = threading.RLock()

    def is_running(self) -> bool:
        return self._initialized

    def start(self) -> None:
        with self._lifecycle_lock:
            if self._initialized:
                return
            self.close()
            try:
                self._initialize()
            except Exception as exc:
                self.last_error = str(exc)
                self.close()
                raise

    def close(self) -> None:
        with self._lifecycle_lock:
            self._initialized = False
            self._modern_confirmed = False
            self.protocol_version = None
            self.protocol_era = None
            self.server_info = {}
            self.server_capabilities = {}
            self.server_instructions = None
            self.supported_versions = []
            self.discovery_result = None
            self.tools_dirty = True
            self._session_id = None
            with self._condition:
                self._responses.clear()
                self._pending.clear()
                self._condition.notify_all()

    def _request_headers(self, method: str | None = None) -> dict[str, str]:
        reserved = {"accept", "content-type", "mcp-method", "mcp-protocol-version", "mcp-session-id"}
        headers = {
            name: value for name, value in self.config.headers.items()
            if name.casefold() not in reserved
        }
        headers["Accept"] = "application/json, text/event-stream"
        headers["Content-Type"] = "application/json"
        if method:
            headers["Mcp-Method"] = method
        if self.protocol_version:
            headers["MCP-Protocol-Version"] = self.protocol_version
        if self._session_id:
            headers["Mcp-Session-Id"] = self._session_id
        return headers

    @staticmethod
    def _sse_message(data_lines: list[str]) -> dict[str, Any] | None:
        if not data_lines:
            return None
        try:
            message = json.loads("\n".join(data_lines))
        except (TypeError, ValueError) as exc:
            raise MCPError("MCP HTTP server returned invalid SSE JSON") from exc
        if not isinstance(message, dict):
            raise MCPError("MCP HTTP server returned a non-object SSE message")
        return message

    def _accept_sse_message(self, message: dict[str, Any], expected_id: int | None) -> dict[str, Any] | None:
        method = message.get("method")
        if method == "notifications/tools/list_changed" and "id" not in message:
            self.tools_dirty = True
        if expected_id is None:
            return None
        response_id = message.get("id")
        if type(response_id) is int and response_id == expected_id:
            return message
        return None

    def _read_sse_response(
        self,
        response,
        *,
        expected_id: int | None,
        timeout: float,
    ) -> dict[str, Any] | None:
        import socket

        data_lines: list[str] = []
        deadline = time.monotonic() + timeout
        while True:
            if time.monotonic() >= deadline:
                raise MCPTimeoutError(f"timed out waiting for MCP HTTP response from {self.config.name}")
            try:
                line = response.readline()
            except (TimeoutError, socket.timeout) as exc:
                raise MCPTimeoutError(f"timed out reading MCP HTTP response from {self.config.name}") from exc
            if not line:
                if data_lines:
                    message = self._sse_message(data_lines)
                    if message is not None:
                        matched = self._accept_sse_message(message, expected_id)
                        if matched is not None:
                            return matched
                break
            if isinstance(line, bytes):
                line = line.decode("utf-8", errors="replace")
            line = line.rstrip("\r\n")
            if not line:
                message = self._sse_message(data_lines)
                data_lines = []
                if message is not None:
                    matched = self._accept_sse_message(message, expected_id)
                    if matched is not None:
                        return matched
                continue
            if line.startswith(":"):
                continue
            if line.startswith("data:"):
                value = line[5:]
                data_lines.append(value[1:] if value.startswith(" ") else value)
        if expected_id is None:
            return None
        raise MCPError(f"MCP HTTP response ended without response id {expected_id}")

    def _read_http_response(
        self,
        response,
        *,
        expected_id: int | None,
        timeout: float,
    ) -> dict[str, Any] | None:
        import socket

        status = int(getattr(response, "status", None) or response.getcode() or 0)
        headers = getattr(response, "headers", None)
        if headers is not None:
            session_id = headers.get("Mcp-Session-Id")
            if session_id:
                self._session_id = str(session_id)
            content_type = str(headers.get("Content-Type", "")).split(";", 1)[0].strip().lower()
        else:
            content_type = ""
        if status == 202:
            response.read()
            if expected_id is not None:
                raise MCPError(f"MCP HTTP server accepted request {expected_id} without a response")
            return None
        if content_type == "text/event-stream":
            return self._read_sse_response(response, expected_id=expected_id, timeout=timeout)
        try:
            body = response.read()
        except (TimeoutError, socket.timeout) as exc:
            raise MCPTimeoutError(f"timed out reading MCP HTTP response from {self.config.name}") from exc
        if not body:
            if status >= 400:
                raise MCPError(f"MCP HTTP server returned HTTP {status} without a response body")
            return None
        try:
            message = json.loads(body.decode("utf-8") if isinstance(body, bytes) else body)
        except (TypeError, ValueError) as exc:
            raise MCPError(f"MCP HTTP server returned invalid JSON (HTTP {status})") from exc
        if not isinstance(message, dict):
            raise MCPError("MCP HTTP server returned a non-object JSON response")
        return message

    def _post(
        self,
        message: dict[str, Any],
        *,
        expected_id: int | None,
        timeout: float,
    ) -> dict[str, Any] | None:
        import socket
        import ssl
        from urllib import error as urllib_error
        from urllib import request as urllib_request

        if not self.config.url:
            raise MCPError(f"MCP HTTP server {self.config.name} has no URL")
        if timeout <= 0:
            raise MCPTimeoutError(f"timed out before requesting MCP HTTP server {self.config.name}")
        ssl_context = None
        try:
            if self.config.ca_file:
                ssl_context = ssl.create_default_context(cafile=self.config.ca_file)
            elif not self.config.verify_ssl:
                ssl_context = ssl._create_unverified_context()
        except (OSError, ssl.SSLError, ValueError) as exc:
            raise MCPError(f"invalid TLS configuration for MCP HTTP server {self.config.name}: {exc}") from exc
        request = urllib_request.Request(
            self.config.url,
            data=_compact_json(message).encode("utf-8"),
            headers=self._request_headers(message.get("method")),
            method="POST",
        )
        with self._http_lock:
            response = None
            try:
                if ssl_context is None:
                    response = urllib_request.urlopen(request, timeout=max(0.1, timeout))
                else:
                    response = urllib_request.urlopen(
                        request, timeout=max(0.1, timeout), context=ssl_context
                    )
            except urllib_error.HTTPError as exc:
                response = exc
            except urllib_error.URLError as exc:
                reason = exc.reason
                if isinstance(reason, (TimeoutError, socket.timeout)):
                    raise MCPTimeoutError(f"timed out contacting MCP HTTP server {self.config.name}") from exc
                raise MCPError(f"MCP HTTP request failed for {self.config.name}: {reason}") from exc
            except (TimeoutError, socket.timeout) as exc:
                raise MCPTimeoutError(f"timed out contacting MCP HTTP server {self.config.name}") from exc
            try:
                return self._read_http_response(response, expected_id=expected_id, timeout=timeout)
            finally:
                if response is not None:
                    response.close()

    def _request_once(self, method: str, params: dict[str, Any] | None, timeout: float) -> dict[str, Any]:
        with self._condition:
            request_id = self._next_id
            self._next_id += 1
        message: dict[str, Any] = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if self.protocol_era == "modern":
            request_params = dict(params or {})
            meta = dict(request_params.get("_meta") or {})
            meta.update({
                _PROTOCOL_VERSION_META: self.protocol_version,
                _CLIENT_INFO_META: dict(_CLIENT_INFO),
                _CLIENT_CAPABILITIES_META: {},
            })
            request_params["_meta"] = meta
            message["params"] = request_params
        elif params is not None:
            message["params"] = params
        try:
            response = self._post(message, expected_id=request_id, timeout=timeout)
        except MCPTimeoutError:
            if method != "initialize":
                try:
                    self._notify(
                        "notifications/cancelled",
                        {"requestId": request_id, "reason": "Request timed out"},
                    )
                except MCPError:
                    pass
            raise
        if response is None:
            raise MCPError(f"MCP HTTP server returned no response to {method}")
        if response.get("jsonrpc") != "2.0" or ("result" in response) == ("error" in response):
            raise MCPError(f"Malformed JSON-RPC response to {method} on {self.config.name}")
        response_id = response.get("id")
        if type(response_id) is not int or response_id != request_id:
            raise MCPError(f"MCP HTTP server returned mismatched response id for {method}")
        if "error" in response:
            error = response["error"]
            if not isinstance(error, dict) or type(error.get("code")) is not int or not isinstance(error.get("message"), str):
                raise MCPError(f"Malformed JSON-RPC error from {self.config.name}")
            raise MCPRPCError(method, self.config.name, error["code"], error["message"], error.get("data"))
        result = response.get("result")
        if not isinstance(result, dict):
            raise MCPError(f"{method} on {self.config.name} returned a non-object result")
        if self.protocol_era == "modern":
            result_type = result.get("resultType", "complete")
            if result_type != "complete":
                raise MCPError(f"{method} returned unsupported resultType {result_type!r}; no optional client capabilities are enabled")
            meta = result.get("_meta", {})
            if not isinstance(meta, dict):
                raise MCPError(f"{method} returned malformed result metadata")
            info = meta.get(_SERVER_INFO_META)
            if info is not None:
                self.server_info = self._validate_server_info(info)
        return result

    def _notify(self, method: str, params: dict[str, Any] | None = None) -> None:
        message: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            message["params"] = params
        self._post(message, expected_id=None, timeout=self.config.timeout_seconds)

    def status(self) -> dict[str, Any]:
        return {
            "transport": "http",
            "running": self._initialized,
            "pid": None,
            "protocol_version": self.protocol_version,
            "protocol_era": self.protocol_era,
            "server_info": dict(self.server_info),
            "server_capabilities": dict(self.server_capabilities),
            "server_instructions": self.server_instructions,
            "supported_versions": list(self.supported_versions),
            "session_bound": bool(self._session_id),
            "tls_verified": self.config.verify_ssl,
            "ca_file_configured": bool(self.config.ca_file),
            "tools_dirty": self.tools_dirty,
            "last_error": self.last_error,
        }


def _parse_discovery_interval(raw: Any) -> float:
    """Parse and clamp ``discovery_interval_seconds`` (0 disables polling); fall back to the default."""
    if raw is None:
        return _DEFAULT_DISCOVERY_POLL_SECONDS
    try:
        if isinstance(raw, bool):
            raise ValueError
        seconds = float(raw)
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError
    except (TypeError, ValueError):
        log.warning(
            "Ignoring invalid discovery_interval_seconds %r; using %ss",
            raw, _DEFAULT_DISCOVERY_POLL_SECONDS,
        )
        return _DEFAULT_DISCOVERY_POLL_SECONDS
    if seconds == 0:
        return 0.0
    return min(_MAX_DISCOVERY_POLL_SECONDS, max(_MIN_DISCOVERY_POLL_SECONDS, seconds))


class MCPClientRegistry:
    """Loads MCP config, owns stdio/HTTP clients, and caches virtual tool schemas."""

    def __init__(
        self,
        *,
        on_catalog_change: Callable[[dict[str, MCPVirtualTool]], None] | None = None,
    ):
        self.config_path = _default_config_path()
        self._config_mtime_ns: int | None = None
        self._last_config_check = 0.0
        self._servers: dict[str, MCPServerConfig] = {}
        self._clients: dict[str, StdioMCPClient] = {}
        self._virtual_tools: dict[str, MCPVirtualTool] = {}
        self._server_virtuals: dict[str, set[str]] = {}
        self._next_retry_at: dict[str, float] = {}
        self._config_error: str | None = None
        self._lock = threading.RLock()
        self._discovery_threads: dict[str, threading.Thread] = {}
        self._discovery_started_at: dict[str, float] = {}
        self._discovery_status: dict[str, str] = {}
        self._on_catalog_change = on_catalog_change
        self._closed = False
        self._initial_discovery_done = False
        self._poll_stop = threading.Event()
        self._poll_wake = threading.Event()
        self._poll_thread: threading.Thread | None = None
        self._poll_interval_seconds = _DEFAULT_DISCOVERY_POLL_SECONDS

    @staticmethod
    def _make_client(config: MCPServerConfig) -> StdioMCPClient:
        if config.transport == "http":
            return StreamableHTTPMCPClient(config)
        return StdioMCPClient(config)

    @property
    def virtual_tools(self) -> dict[str, MCPVirtualTool]:
        with self._lock:
            return dict(self._virtual_tools)

    def _emit_catalog_change(self, snapshot: dict[str, MCPVirtualTool]) -> None:
        cb = self._on_catalog_change
        if cb is not None:
            try:
                cb(snapshot)
            except Exception:
                log.debug("MCP catalog change callback failed", exc_info=True)

    def close_all(self) -> None:
        with self._lock:
            self._closed = True
            self._poll_stop.set()
            self._poll_wake.set()
            poll_thread = self._poll_thread
            self._poll_thread = None
            clients = list(self._clients.values())
            threads = list(self._discovery_threads.values())
        current = threading.current_thread()
        if poll_thread is not None and poll_thread is not current and poll_thread.is_alive():
            poll_thread.join(timeout=2.0)
        for client in clients:
            client.close()
        for thread in threads:
            if thread is not current and thread.is_alive():
                thread.join(timeout=2.0)
        with self._lock:
            remaining = [c for c in self._clients.values() if c not in clients]
            self._clients.clear()
            self._discovery_threads.clear()
        for client in remaining:
            client.close()

    def refresh(
        self,
        server: str | None = None,
        force: bool = False,
        wait_seconds: float | None = 0.0,
        enabled: Iterable[str] | None = None,
    ) -> str:
        self._load_config(force=True)
        names: list[str]
        with self._lock:
            if server:
                name = _clean_token(server)
                if name not in self._servers:
                    return f"ERROR: unknown MCP server {server!r}. Configured servers: {', '.join(sorted(self._servers)) or '(none)'}"
                names = [name]
            else:
                names = sorted(self._servers)
        for name in names:
            self._schedule_discovery(name, force=force)
        self._wait_for_discovery(names, wait_seconds or 0.0)
        return self.status_text(enabled=set(enabled) if enabled is not None else None)

    def sync_for_publish(self) -> None:
        # Poll config without ever performing network I/O or launching MCP servers.
        self._load_config(force=False)

    def _load_config(self, force: bool = False) -> None:
        catalog_snapshot: dict[str, MCPVirtualTool] | None = None
        interval_changed = False
        from_poller = False
        with self._lock:
            from_poller = threading.current_thread() is self._poll_thread
            now = time.monotonic()
            if not force and now - self._last_config_check < _CONFIG_POLL_SECONDS:
                return
            self._last_config_check = now

            path = _default_config_path()
            if path != self.config_path:
                self.config_path = path
                force = True
                self._config_mtime_ns = None

            try:
                mtime_ns = path.stat().st_mtime_ns if path.exists() else None
                if not force and mtime_ns == self._config_mtime_ns:
                    return
                raw = _load_config_document(path)
                servers = _normalize_config(raw)
                interval = _parse_discovery_interval(raw.get("discovery_interval_seconds"))
                interval_changed = interval != self._poll_interval_seconds
                self._poll_interval_seconds = interval
                self._config_error = None
            except Exception as exc:
                self._config_error = str(exc)
                log.warning("Could not load MCP config %s: %s", path, exc)
                return

            removed = set(self._servers) - set(servers)
            changed = {
                name
                for name, cfg in servers.items()
                if self._servers.get(name) != cfg
            }
            clients_to_close: list[StdioMCPClient] = []
            for name in removed | changed:
                client = self._clients.pop(name, None)
                if client is not None:
                    clients_to_close.append(client)
                self._remove_server_virtuals(name)
                self._next_retry_at.pop(name, None)
                self._discovery_status.pop(name, None)

            self._servers = servers
            self._config_mtime_ns = mtime_ns
            if removed or changed:
                catalog_snapshot = dict(self._virtual_tools)

        for client in clients_to_close:
            client.close()
        if interval_changed and not from_poller:
            self._poll_wake.set()
        if catalog_snapshot is not None:
            self._emit_catalog_change(catalog_snapshot)

    def set_poll_interval(self, seconds: float) -> None:
        """Apply a live discovery interval update immediately without racing disk persistence."""
        interval = _parse_discovery_interval(seconds)
        start_poller = False
        with self._lock:
            changed = interval != self._poll_interval_seconds
            self._poll_interval_seconds = interval
            alive = self._poll_thread is not None and self._poll_thread.is_alive()
            if interval > 0 and not alive and self._initial_discovery_done and not self._closed:
                start_poller = True
        if start_poller:
            self.begin_polling(immediate=False)
        elif changed:
            self._poll_wake.set()

    def begin_polling(self, *, immediate: bool = True) -> None:
        """Start the idempotent background discovery poller daemon thread."""
        with self._lock:
            if (
                self._closed
                or self._poll_interval_seconds <= 0
                or (self._poll_thread is not None and self._poll_thread.is_alive())
            ):
                return
            self._poll_stop.clear()
            self._poll_wake.clear()
            thread = threading.Thread(
                target=self._poll_loop,
                args=(immediate,),
                name="mcp-discovery-poll",
                daemon=True,
            )
            self._poll_thread = thread
            thread.start()

    def _poll_loop(self, immediate: bool = True) -> None:
        first = True
        if not immediate:
            try:
                self._load_config(force=False)
            except Exception:
                log.debug("MCP background config load failed", exc_info=True)
            if self._poll_stop.is_set():
                return
            with self._lock:
                interval = self._poll_interval_seconds
            self._poll_wake.wait(timeout=interval if interval > 0 else None)
            self._poll_wake.clear()
            first = False
        while not self._poll_stop.is_set():
            with self._lock:
                interval = self._poll_interval_seconds
            if interval <= 0:
                self._poll_wake.wait()
                self._poll_wake.clear()
                continue
            try:
                self._load_config(force=first)
                if self._poll_stop.is_set():
                    return
                with self._lock:
                    if self._poll_interval_seconds <= 0:
                        continue
                self._discover_all()
            except Exception:
                log.debug("MCP background discovery poll failed", exc_info=True)
            first = False
            with self._lock:
                interval = self._poll_interval_seconds
            self._poll_wake.wait(timeout=interval if interval > 0 else None)
            self._poll_wake.clear()

    def _discover_all(self, force: bool = False) -> None:
        with self._lock:
            names = sorted(self._servers)
        for name in names:
            self._schedule_discovery(name, force=force)

    def _schedule_discovery(self, name: str, force: bool = False) -> None:
        now = time.monotonic()
        catalog_snapshot: dict[str, MCPVirtualTool] | None = None
        with self._lock:
            if self._closed:
                return
            cfg = self._servers.get(name)
            if cfg is None or not cfg.enabled:
                had_virtuals = bool(self._server_virtuals.get(name))
                self._remove_server_virtuals(name)
                self._discovery_status[name] = "disabled"
                if had_virtuals:
                    catalog_snapshot = dict(self._virtual_tools)
            else:
                thread = self._discovery_threads.get(name)
                if thread is not None and thread.is_alive():
                    return
                if not force and now < self._next_retry_at.get(name, 0.0):
                    return
                self._discovery_status[name] = "queued"
                thread = threading.Thread(
                    target=self._discover_server,
                    args=(name, force),
                    name=f"mcp-discover-{name}",
                    daemon=True,
                )
                self._discovery_threads[name] = thread
                self._discovery_started_at[name] = now
                thread.start()
        if catalog_snapshot is not None:
            self._emit_catalog_change(catalog_snapshot)

    def _wait_for_discovery(
        self, names: list[str], wait_seconds: float, *, max_cap: float = 10.0
    ) -> None:
        if wait_seconds <= 0:
            return
        deadline = time.monotonic() + min(wait_seconds, max_cap)
        for name in names:
            with self._lock:
                thread = self._discovery_threads.get(name)
            if thread is None:
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            thread.join(timeout=remaining)

    def ensure_initial_discovery(self) -> None:
        """Run one-time lazy server discovery before the first MCP tool call, then start polling."""
        with self._lock:
            if self._closed or self._initial_discovery_done:
                return
        self._load_config(force=True)
        with self._lock:
            if self._closed:
                return
            names = [
                name
                for name, cfg in sorted(self._servers.items())
                if cfg.enabled
                and (
                    name not in self._server_virtuals
                    or getattr(self._clients.get(name), "tools_dirty", False)
                )
            ]
            max_wait = max((self._servers[n].timeout_seconds for n in names), default=0.0)
        for name in names:
            self._schedule_discovery(name)
        if names:
            self._wait_for_discovery(
                names,
                max_wait + 1.0,
                max_cap=_MAX_SERVER_TIMEOUT_SECONDS + 1.0,
            )
        with self._lock:
            if self._closed:
                return
            self._initial_discovery_done = True
        self.begin_polling(immediate=False)

    def _discover_server(self, name: str, force: bool = False) -> None:
        now = time.monotonic()
        with self._lock:
            if self._closed:
                if self._discovery_threads.get(name) is threading.current_thread():
                    self._discovery_threads.pop(name, None)
                return
            cfg = self._servers.get(name)
            if cfg is None or not cfg.enabled:
                self._discovery_status[name] = "disabled"
                return
            if not force and now < self._next_retry_at.get(name, 0.0):
                self._discovery_status[name] = "backoff"
                return
            client = self._clients.get(name)
            if client is None:
                client = self._make_client(cfg)
                self._clients[name] = client
            self._discovery_status[name] = "running"
            self._discovery_started_at[name] = now
        try:
            tools = client.list_tools()
        except Exception as exc:
            with self._lock:
                if self._closed or self._clients.get(name) is not client or self._servers.get(name) != cfg:
                    if self._discovery_threads.get(name) is threading.current_thread():
                        self._discovery_threads.pop(name, None)
                    return
                client.last_error = str(exc)
                self._next_retry_at[name] = time.monotonic() + _DISCOVERY_RETRY_SECONDS
                self._discovery_status[name] = f"error: {type(exc).__name__}: {exc}"
                current = threading.current_thread()
                if self._discovery_threads.get(name) is current:
                    self._discovery_threads.pop(name, None)
            log.warning("Could not discover tools for MCP server %s: %s", name, exc)
            return
        catalog_snapshot: dict[str, MCPVirtualTool] | None = None
        with self._lock:
            if self._closed or self._clients.get(name) is not client or self._servers.get(name) != cfg:
                if self._discovery_threads.get(name) is threading.current_thread():
                    self._discovery_threads.pop(name, None)
                return
            previous = {
                vn: self._virtual_tools[vn]
                for vn in self._server_virtuals.get(name, ())
                if vn in self._virtual_tools
            }
            self._install_virtual_tools(name, tools)
            self._next_retry_at.pop(name, None)
            self._discovery_status[name] = f"ok: {len(tools)} tool(s)"
            current = threading.current_thread()
            if self._discovery_threads.get(name) is current:
                self._discovery_threads.pop(name, None)
            installed = {
                vn: self._virtual_tools[vn]
                for vn in self._server_virtuals.get(name, ())
                if vn in self._virtual_tools
            }
            if previous != installed:
                catalog_snapshot = dict(self._virtual_tools)
        if catalog_snapshot is not None:
            self._emit_catalog_change(catalog_snapshot)

    def _remove_server_virtuals(self, server_name: str) -> None:
        for virtual_name in self._server_virtuals.pop(server_name, set()):
            self._virtual_tools.pop(virtual_name, None)

    def _install_virtual_tools(self, server_name: str, tools: list[dict[str, Any]]) -> None:
        self._remove_server_virtuals(server_name)
        installed: set[str] = set()
        used_names = set(self._virtual_tools) | _RESERVED_CONTROL_NAMES
        for tool in tools:
            raw_name = str(tool.get("name") or "").strip()
            if not raw_name:
                continue
            description = str(tool.get("description") or f"MCP tool {raw_name} from server {server_name}")
            input_schema = tool.get("inputSchema")
            if not isinstance(input_schema, dict):
                input_schema = {"type": "object", "properties": {}}
            schema = self._openai_tool_schema(server_name, raw_name, description, input_schema)
            virtual_name = schema["function"]["name"]
            if virtual_name in used_names:
                digest = hashlib.sha1(f"{server_name}:{raw_name}".encode("utf-8")).hexdigest()[:8]
                virtual_name = _shorten_tool_name(f"{virtual_name}_{digest}")
                schema["function"]["name"] = virtual_name
            used_names.add(virtual_name)
            installed.add(virtual_name)
            self._virtual_tools[virtual_name] = MCPVirtualTool(
                virtual_name=virtual_name,
                server_name=server_name,
                tool_name=raw_name,
                schema=schema,
                description=description,
            )
        self._server_virtuals[server_name] = installed

    def _openai_tool_schema(
        self,
        server_name: str,
        tool_name: str,
        description: str,
        input_schema: dict[str, Any],
    ) -> dict[str, Any]:
        cfg = self._servers[server_name]
        prefix = cfg.tool_prefix if cfg.tool_prefix is not None else f"mcp_{_clean_token(server_name)}_"
        virtual_name = _shorten_tool_name(prefix + _clean_token(tool_name))
        parameters = dict(input_schema)
        parameters.setdefault("type", "object")
        parameters.setdefault("properties", {})
        return {
            "type": "function",
            "function": {
                "name": virtual_name,
                "description": f"[MCP:{server_name}/{tool_name}] {description}",
                "parameters": parameters,
            },
        }

    def search_tools(
        self,
        query: str = "",
        server: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Search names/descriptions; discover missing or dirty catalogs, never call tools."""
        _validate_search_args(query=query, server=server, limit=limit, offset=offset)
        self._load_config(force=False)
        with self._lock:
            if server is not None and _clean_token(server) not in self._servers:
                raise MCPError(f"unknown MCP server {server!r}")
            names = [_clean_token(server)] if server is not None else sorted(self._servers)
            discover = [
                name
                for name in names
                if self._servers[name].enabled
                and (
                    name not in self._server_virtuals
                    or getattr(self._clients.get(name), "tools_dirty", False)
                )
            ]
        for name in discover:
            self._schedule_discovery(name)
        self._wait_for_discovery(discover, 1.0)
        terms = query.casefold().split()
        with self._lock:
            matches = []
            for tool in sorted(self._virtual_tools.values(), key=lambda item: item.virtual_name):
                if tool.server_name not in names:
                    continue
                text = " ".join((tool.virtual_name, tool.server_name, tool.tool_name, tool.description)).casefold()
                if not all(term in text for term in terms):
                    continue
                matches.append({
                    "name": tool.virtual_name,
                    "server": tool.server_name,
                    "tool": tool.tool_name,
                    "description": tool.description[:320],
                })
            return {
                "matches": matches[offset : offset + limit],
                "total": len(matches),
                "next_offset": offset + limit if offset + limit < len(matches) else None,
                "discovery": {
                    name: self._discovery_status.get(name, "idle") if self._servers[name].enabled else "disabled"
                    for name in names
                    if name in self._servers
                },
                "config_error": self._config_error,
            }

    def call_virtual_tool(self, virtual_name: str, arguments: dict[str, Any]) -> str:
        text, _ = self.call_virtual_tool_with_attachments(virtual_name, arguments)
        return text

    def call_virtual_tool_with_attachments(
        self, virtual_name: str, arguments: dict[str, Any]
    ) -> tuple[str, tuple["MCPAttachment", ...]]:
        with self._lock:
            if self._closed:
                return "ERROR: MCP client registry is closed.", ()
            mapping = self._virtual_tools.get(virtual_name)
            if mapping is None:
                return f"ERROR: unknown MCP virtual tool {virtual_name!r}. Run mcp_list_tools and mcp_status.", ()
            cfg = self._servers.get(mapping.server_name)
            if cfg is None or not cfg.enabled:
                return f"ERROR: MCP server {mapping.server_name!r} is no longer configured or enabled.", ()
            client = self._clients.get(mapping.server_name)
            if client is None:
                client = self._make_client(cfg)
                self._clients[mapping.server_name] = client
        try:
            result = client.call_tool(mapping.tool_name, arguments or {})
            return _extract_call_result(mapping, result)
        except Exception as exc:
            client.last_error = str(exc)
            return f"ERROR: MCP tool {mapping.server_name}/{mapping.tool_name} failed: {exc}", ()

    def status_text(self, enabled: Iterable[str] | None = None) -> str:
        self._load_config(force=False)
        enabled_set = set(enabled) if enabled is not None else None
        lines = []
        with self._lock:
            if self._config_error:
                lines.append("Config error: " + _brief(self._config_error))
            for name, cfg in sorted(self._servers.items()):
                client = self._clients.get(name)
                discovery = self._discovery_status.get(name, "idle")
                running = client is not None and client.is_running()
                phase = "connected" if running else "not connected"
                if discovery in {"queued", "running"}:
                    phase = "discovering"
                if not cfg.enabled:
                    phase = "disabled"
                if phase == "connected" and client is not None and client.protocol_version:
                    phase += f" (MCP {client.protocol_version})"
                tools = self._server_virtuals.get(name)
                catalog = (
                    "catalog not loaded"
                    if tools is None
                    else f"{len(tools)} {'cached ' if not running else ''}tool{'s' if len(tools) != 1 else ''}"
                )
                parts = [f"{name}: {phase}", catalog]
                if enabled_set is not None:
                    parts.append(f"{len((tools or set()) & enabled_set)} enabled")
                if tools is not None and client is not None and client.tools_dirty:
                    parts.append("catalog stale; search to refresh")
                error = discovery if discovery.startswith("error:") else (client.last_error if client else None)
                if error:
                    parts.append(_brief(error) if str(error).startswith("error:") else "error: " + _brief(error))
                retry = self._next_retry_at.get(name, 0.0) - time.monotonic()
                if retry > 0:
                    parts.append(f"retry in {int(retry) + 1}s")
                lines.append("; ".join(parts))
            if not self._servers:
                lines.append("No MCP servers configured.")
        return "\n".join(lines)


# ---------------------------------------------------------------------------
# Pure formatting & validation helpers
# ---------------------------------------------------------------------------

def _validate_search_args(
    *,
    query: Any = "",
    server: Any = None,
    limit: Any = 20,
    offset: Any = 0,
) -> None:
    if not isinstance(query, str) or (server is not None and not isinstance(server, str)):
        raise MCPError("query and server must be strings")
    if type(limit) is not int or not 1 <= limit <= 50:
        raise MCPError("limit must be an integer from 1 to 50")
    if type(offset) is not int or offset < 0:
        raise MCPError("offset must be a nonnegative integer")


def _brief(text: Any, limit: int = 200) -> str:
    text = " ".join(str(text).split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def _format_search_result(result: dict[str, Any], enabled: set[str]) -> str:
    lines = [
        f"{item['name']}{' [enabled]' if item['name'] in enabled else ''} — {_brief(item['description'])}"
        for item in result["matches"]
    ]
    if not lines:
        if result["total"]:
            lines.append(f"No results on this page; {result['total']} matches total. Retry with offset=0.")
        elif not result["discovery"] and not result["config_error"]:
            lines.append("No MCP servers configured.")
        else:
            lines.append("No matching MCP tools in the loaded catalog.")
    if result["next_offset"] is not None:
        lines.append(f"More matches: use offset={result['next_offset']} with the same query and server ({result['total']} total).")
    for server, status in result["discovery"].items():
        if status in {"queued", "running"}:
            lines.append(f"{server}: discovery pending; retry search shortly.")
        elif status == "disabled":
            lines.append(f"{server}: disabled.")
        elif status == "backoff":
            lines.append(f"{server}: discovery retry delayed; see mcp_status.")
        elif status.startswith("error:"):
            lines.append(f"{server}: discovery failed — {_brief(status[6:])}. See mcp_status.")
    if result["config_error"]:
        lines.append("Config error: " + _brief(result["config_error"]))
    return "\n".join(lines)


_STANDARD_MIME_RE = re.compile(r"[a-z0-9!#$&^_.+-]+/[a-z0-9!#$&^_.+-]+\Z")
_DEFAULT_MAX_ATTACHMENTS = 8
_DEFAULT_MAX_ATTACHMENT_BYTES_EACH = 10 * 1024 * 1024
_DEFAULT_MAX_ATTACHMENT_BYTES_TOTAL = 20 * 1024 * 1024


@dataclass(frozen=True)
class MCPAttachment:
    """Validated binary attachment decoded from an MCP tool result."""

    media_type: str
    data: bytes
    filename: str | None = None
    source_path: str = ""


def _attachment_limits() -> tuple[int, int, int]:
    try:
        from agent_zoo.features.attachments.validation import (
            MAX_USER_ATTACHMENT_BYTES_EACH,
            MAX_USER_ATTACHMENT_BYTES_TOTAL,
            MAX_USER_ATTACHMENTS,
        )
        return int(MAX_USER_ATTACHMENTS), int(MAX_USER_ATTACHMENT_BYTES_EACH), int(MAX_USER_ATTACHMENT_BYTES_TOTAL)
    except Exception:
        return _DEFAULT_MAX_ATTACHMENTS, _DEFAULT_MAX_ATTACHMENT_BYTES_EACH, _DEFAULT_MAX_ATTACHMENT_BYTES_TOTAL


def _normalize_mcp_mime(raw: Any) -> str:
    mt = str(raw or "").split(";", 1)[0].strip().lower()
    return "image/jpeg" if mt == "image/jpg" else mt


def _decode_mcp_attachment(
    raw_data: Any,
    raw_mime: Any,
    *,
    source_uri: str = "",
) -> tuple[MCPAttachment | None, str]:
    if not isinstance(raw_data, str) or not raw_data.strip():
        return None, "missing base64 payload"
    b64 = raw_data.strip()
    mime = _normalize_mcp_mime(raw_mime)
    if b64.startswith("data:") and ";base64," in b64[:128]:
        header, b64 = b64.split(";base64,", 1)
        if not mime or mime.endswith("/*"):
            mime = _normalize_mcp_mime(header[5:])
    b64 = re.sub(r"\s+", "", b64)
    _, max_each, _ = _attachment_limits()
    if not b64:
        return None, "missing base64 payload"
    if len(b64) > (max_each * 4 // 3) + 64:
        return None, f"payload exceeds {max_each:,}-byte attachment limit"
    try:
        raw_bytes = base64.b64decode(b64, validate=True)
    except (binascii.Error, ValueError):
        return None, "invalid base64 data"
    if not raw_bytes:
        return None, "empty payload"
    if len(raw_bytes) > max_each:
        return None, f"payload ({len(raw_bytes):,} bytes) exceeds {max_each:,}-byte limit"

    try:
        from agent_zoo.features.attachments.validation import (
            NATIVE_BLOB_MEDIA_TYPES,
            sniff_media_type,
            validate_tool_blob_data,
        )
    except Exception:
        sniff_media_type = None
        validate_tool_blob_data = None
        NATIVE_BLOB_MEDIA_TYPES = ()

    sniffed = sniff_media_type(raw_bytes) if callable(sniff_media_type) else None
    if not mime or mime.endswith("/*") or mime == "application/octet-stream":
        if sniffed:
            mime = sniffed
        elif source_uri:
            guessed = _normalize_mcp_mime(mimetypes.guess_type(source_uri)[0])
            if guessed:
                mime = guessed
    elif sniffed in NATIVE_BLOB_MEDIA_TYPES and mime in NATIVE_BLOB_MEDIA_TYPES and mime != sniffed:
        # Servers occasionally mislabel PNG/JPEG/WebP screenshots; prefer sniffed native image type.
        mime = sniffed

    if not mime or mime == "application/octet-stream" or not _STANDARD_MIME_RE.match(mime):
        return None, f"unsupported or missing media type {mime or 'unknown'!r}"

    filename: str | None = None
    if source_uri:
        candidate = source_uri.rsplit("/", 1)[-1].split("?", 1)[0].split("#", 1)[0].strip()
        if (
            candidate
            and candidate not in {".", ".."}
            and "/" not in candidate
            and "\\" not in candidate
            and "\x00" not in candidate
        ):
            filename = candidate[:120]
    if callable(validate_tool_blob_data) and mime in NATIVE_BLOB_MEDIA_TYPES:
        try:
            validate_tool_blob_data(mime, raw_bytes, filename or "attachment")
        except ValueError as exc:
            return None, str(exc)
    return MCPAttachment(media_type=mime, data=raw_bytes, filename=filename, source_path=source_uri), ""


def _extract_call_result(mapping: MCPVirtualTool, result: dict[str, Any]) -> tuple[str, tuple[MCPAttachment, ...]]:
    prefix = "MCP TOOL ERROR" if result.get("isError") else "MCP TOOL RESULT"
    lines = [f"{prefix}: {mapping.server_name}/{mapping.tool_name}"]
    attachments: list[MCPAttachment] = []
    max_count, _, max_total = _attachment_limits()
    used_bytes = 0
    content = result.get("content")

    def _try_attach(kind: str, raw_data: Any, raw_mime: Any, uri: str = "") -> str:
        nonlocal used_bytes
        if len(attachments) >= max_count:
            return f"[{kind} omitted: exceeds {max_count}-attachment limit per tool call]"
        att, reason = _decode_mcp_attachment(raw_data, raw_mime, source_uri=uri)
        if att is None:
            mime_note = f"; mimeType={raw_mime}" if raw_mime else ""
            uri_note = f"; uri={uri}" if uri else ""
            return f"[{kind} omitted: {reason}{mime_note}{uri_note}]"
        if used_bytes + len(att.data) > max_total:
            return f"[{kind} omitted: total attachments exceed {max_total:,}-byte limit]"
        attachments.append(att)
        used_bytes += len(att.data)
        uri_note = f", uri={uri}" if uri else ""
        if att.filename:
            return f"[attached {kind}: {att.filename} ({att.media_type}, {len(att.data):,} bytes{uri_note})]"
        return f"[attached {kind} ({att.media_type}, {len(att.data):,} bytes{uri_note})]"

    structured = result.get("structuredContent")
    if isinstance(content, list) and content:
        for index, block in enumerate(content, start=1):
            if not isinstance(block, dict):
                lines.append(f"\n[{index}] {_json_dump(block)}")
                continue
            block_type = block.get("type")
            if block_type == "text":
                lines.append(str(block.get("text") or ""))
            elif block_type == "image":
                lines.append(_try_attach("image", block.get("data"), block.get("mimeType")))
            elif block_type == "audio":
                lines.append(_try_attach("audio", block.get("data"), block.get("mimeType")))
            elif block_type == "resource":
                res = block.get("resource", block)
                if isinstance(res, dict) and isinstance(res.get("blob"), str):
                    lines.append(
                        _try_attach(
                            "resource",
                            res.get("blob"),
                            res.get("mimeType"),
                            uri=str(res.get("uri") or ""),
                        )
                    )
                else:
                    lines.append("[resource content]\n" + _json_dump(res))
            else:
                lines.append(_json_dump(block))
    if structured is not None:
        lines.append("\nstructuredContent:\n" + _json_dump(structured))
    if not isinstance(content, list) or not content:
        if structured is None:
            lines.append(_json_dump(result))
    return "\n".join(line for line in lines if line is not None), tuple(attachments)


def _format_call_result(mapping: MCPVirtualTool, result: dict[str, Any]) -> str:
    text, _ = _extract_call_result(mapping, result)
    return text


# ---------------------------------------------------------------------------
# Pure Sans-I/O Events, IoRequests, Outcomes, and In-Memory Catalog
# ---------------------------------------------------------------------------

@dataclass
class MCPRequest(IoRequest):
    """Base class for all MCP client driver IO requests."""


@dataclass
class MCPInitRequest(MCPRequest):
    """Ensure lazy initial MCP server discovery has completed and return the catalog."""


@dataclass
class MCPStatusRequest(MCPRequest):
    """Request formatted MCP server status text."""

    enabled: tuple[str, ...] | None = None


@dataclass
class MCPSearchRequest(MCPRequest):
    """Search the MCP tool catalog (discovering missing/dirty servers with bounded wait)."""

    query: str = ""
    server: str | None = None
    limit: int = 20
    offset: int = 0


@dataclass
class MCPCallToolRequest(MCPRequest):
    """Invoke a published virtual MCP endpoint over MCP ``tools/call``."""

    virtual_name: str
    arguments: dict[str, Any] = field(default_factory=dict)


@dataclass
class MCPSyncCatalogRequest(MCPRequest):
    """Poll MCP config without starting servers and return the current catalog snapshot."""

    force: bool = False
    discovery_interval_seconds: float | None = None


@dataclass(frozen=True)
class MCPInitResult:
    """Driver response for ``MCPInitRequest``."""

    catalog: dict[str, MCPVirtualTool] = field(default_factory=dict)


@dataclass(frozen=True)
class MCPStatusResult:
    """Driver response for ``MCPStatusRequest``."""

    text: str
    catalog: dict[str, MCPVirtualTool] = field(default_factory=dict)


@dataclass(frozen=True)
class MCPSearchResult:
    """Driver response for ``MCPSearchRequest``."""

    result: dict[str, Any]
    catalog: dict[str, MCPVirtualTool] = field(default_factory=dict)


@dataclass(frozen=True)
class MCPCallResult:
    """Driver response for ``MCPCallToolRequest``."""

    text: str
    is_error: bool = False
    catalog: dict[str, MCPVirtualTool] | None = None
    attachments: tuple[MCPAttachment, ...] = ()


@dataclass(frozen=True)
class MCPSyncResult:
    """Driver response for ``MCPSyncCatalogRequest``."""

    catalog: dict[str, MCPVirtualTool] = field(default_factory=dict)


@dataclass
class MCPCatalogUpdated(Event):
    """Event emitted when the discovered MCP virtual tool catalog changes."""

    catalog: dict[str, MCPVirtualTool] = field(default_factory=dict)


class MCPCatalog:
    """Pure in-memory view of discovered virtual MCP tools shared by pipeline components.

    Contains only pure schema metadata (zero subprocesses, sockets, threads, or
    file I/O). Kept outside durable ``State`` attributes so session persistence
    records only durable ``mcp_client`` state.
    """

    def __init__(self, tools: dict[str, MCPVirtualTool] | None = None) -> None:
        self._virtual_tools: dict[str, MCPVirtualTool] = dict(tools or {})

    @property
    def virtual_tools(self) -> dict[str, MCPVirtualTool]:
        return dict(self._virtual_tools)

    def update(self, tools: dict[str, MCPVirtualTool]) -> None:
        self._virtual_tools = dict(tools)

    def get(self, name: str) -> MCPVirtualTool | None:
        return self._virtual_tools.get(name)

    def __contains__(self, name: object) -> bool:
        return name in self._virtual_tools


@dataclass
class MCPClientState:
    """Durable per-session MCP virtual tool selection and schema-dump tracking."""

    enabled_tools: list[str] = field(default_factory=list)
    # virtual_name -> {"entry": int, "hash": str} of the latest schema dump so
    # mcp_call_tool validation errors re-dump only after compaction/forget or drift.
    schema_dumps: dict[str, dict[str, Any]] = field(default_factory=dict)


MCP_CLIENT_DURABLE_SPEC = DurableSpec(
    name="mcp_client",
    cls=MCPClientState,
    version=2,
    migrate={1: lambda data: data},
    on_fork="copy",
)


@dataclass
class MCPClientRuntime:
    """Strictly ephemeral per-session MCP runtime state (never serialized)."""

    catalog: MCPCatalog = field(default_factory=MCPCatalog)
    initialized: bool = False
    next_invocation_id: int = 1
    detached_ops: dict[str, dict[str, Any]] = field(default_factory=dict)
    pending_interrupt_attachments: list[list[dict[str, Any]]] = field(default_factory=list)
    active_call_phase: dict[str, tuple[str, str | None]] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Runtime Driver (imperative IO shell)
# ---------------------------------------------------------------------------

class MCPClientDriver(ThreadPoolDriver):
    """Runtime IO driver owning ``MCPClientRegistry`` and executing ``MCPRequest``s."""

    durability = "process_bound"
    request_types = (MCPRequest,)
    max_workers = 4
    worker_prefix = "agent-zoo-mcp"
    interrupt_on_quiesce = True

    def __init__(
        self,
        registry: MCPClientRegistry | None = None,
        *,
        max_workers: int = 4,
    ) -> None:
        super().__init__(max_workers=max_workers)
        self.registry = registry if registry is not None else MCPClientRegistry()

    def start(self, emit: EmitFn) -> None:
        super().start(emit)
        self.registry._on_catalog_change = self._on_catalog_change
        initial = self.registry.virtual_tools
        if initial:
            self._safe_emit(MCPCatalogUpdated(catalog=initial))

    def _on_catalog_change(self, catalog: dict[str, MCPVirtualTool]) -> None:
        with self._lock:
            if self._closed:
                return
        self._safe_emit(MCPCatalogUpdated(catalog=dict(catalog)))

    def on_close(self) -> None:
        self.registry._on_catalog_change = None
        self.registry.close_all()

    def execute(self, req: IoRequest) -> Any:
        if isinstance(req, MCPInitRequest):
            self.registry.ensure_initial_discovery()
            return MCPInitResult(catalog=self.registry.virtual_tools)
        if isinstance(req, MCPStatusRequest):
            self.registry.ensure_initial_discovery()
            enabled = set(req.enabled) if req.enabled is not None else None
            text = self.registry.status_text(enabled=enabled)
            return MCPStatusResult(text=text, catalog=self.registry.virtual_tools)
        if isinstance(req, MCPSearchRequest):
            self.registry.ensure_initial_discovery()
            result = self.registry.search_tools(
                query=req.query,
                server=req.server,
                limit=req.limit,
                offset=req.offset,
            )
            return MCPSearchResult(result=result, catalog=self.registry.virtual_tools)
        if isinstance(req, MCPCallToolRequest):
            self.registry.ensure_initial_discovery()
            text, attachments = self.registry.call_virtual_tool_with_attachments(
                req.virtual_name, dict(req.arguments)
            )
            is_error = text.startswith(("ERROR:", "MCP TOOL ERROR"))
            return MCPCallResult(
                text=text,
                is_error=is_error,
                catalog=self.registry.virtual_tools,
                attachments=attachments,
            )
        if isinstance(req, MCPSyncCatalogRequest):
            if req.force:
                self.registry._load_config(force=True)
            else:
                self.registry.sync_for_publish()
            if req.discovery_interval_seconds is not None:
                self.registry.set_poll_interval(req.discovery_interval_seconds)
            return MCPSyncResult(catalog=self.registry.virtual_tools)
        raise TypeError(f"Unsupported MCPRequest: {type(req).__name__}")


# ---------------------------------------------------------------------------
# Pure Sans-I/O Pipeline Tools & Event Components
# ---------------------------------------------------------------------------

def _mcp_state(state: State) -> MCPClientState:
    return state.durable(MCP_CLIENT_DURABLE_SPEC)


def _enabled_names(state: State) -> set[str]:
    names = _mcp_state(state).enabled_tools
    return {name for name in names if isinstance(name, str)} if isinstance(names, list) else set()


def _mcp_runtime(state: State, shared: MCPCatalog) -> MCPClientRuntime:
    return state.runtime("mcp_client", lambda: MCPClientRuntime(catalog=shared))


def _session_catalog(state: State, shared: MCPCatalog) -> MCPCatalog:
    return _mcp_runtime(state, shared).catalog


def _update_catalog(state: State, shared: MCPCatalog, tools: dict[str, MCPVirtualTool]) -> MCPCatalog:
    shared.update(tools)
    cat = _session_catalog(state, shared)
    if cat is not shared:
        cat.update(tools)
    return cat


def _owns_endpoint(entry: Any) -> bool:
    if not isinstance(entry, dict):
        return False
    # Recognize legacy eager publication as well as entries from this version.
    function = entry.get("schema", {}).get("function", {})
    return entry.get("mcp_endpoint") is True or str(function.get("description", "")).startswith("[MCP:")


def _remove_owned_endpoints(state: State) -> None:
    """Strip every published MCP virtual endpoint from ``state.tool_schemas``."""
    for name, entry in list(state.tool_schemas.items()):
        if _owns_endpoint(entry):
            del state.tool_schemas[name]


def _publish_virtual_schemas(state: State, catalog: MCPCatalog) -> None:
    """Publish only explicitly enabled virtual MCP endpoints onto ``state.tool_schemas``."""
    _remove_owned_endpoints(state)
    vtools = catalog.virtual_tools
    for name in sorted(_enabled_names(state) & vtools.keys()):
        if name in state.tool_schemas:
            log.warning("MCP endpoint %s conflicts with another tool; not published", name)
            continue
        state.tool_schemas[name] = {
            "available": True,
            "schema": vtools[name].schema,
            "mcp_endpoint": True,
        }


# ---------------------------------------------------------------------------
# Proxy-mode helpers: schema visibility, argument validation, target resolution
# ---------------------------------------------------------------------------

def _entry_index(entry: Any, pos: int) -> int:
    try:
        return int(getattr(entry, "index", pos))
    except (TypeError, ValueError):
        return pos


def _current_entry_index(state: State) -> int:
    entries = getattr(state, "entries", None) or []
    if not entries:
        return -1
    return _entry_index(entries[-1], len(entries) - 1)


def _current_turn(state: State) -> int:
    step = getattr(state, "step", None)
    if step is not None:
        try:
            return int(step)
        except (TypeError, ValueError):
            pass
    entries = getattr(state, "entries", None) or []
    if entries:
        try:
            return int(getattr(entries[-1], "step", len(entries) - 1))
        except (TypeError, ValueError):
            return len(entries) - 1
    return 0


def _latest_applicable_handoff(state: State) -> Any | None:
    """Duck-typed mirror of agent-zoo's ``latest_applicable_handoff``."""
    docs = list(getattr(getattr(state, "context_compaction", None), "handoff_docs", None) or ())
    if not docs:
        return None
    turn = _current_turn(state)
    entry_idx = _current_entry_index(state)
    for doc in reversed(docs):
        if getattr(doc, "error", None):
            continue
        try:
            if (
                int(getattr(doc, "source_end_turn", 0)) <= turn
                and int(getattr(doc, "source_end_entry_index", -1)) <= entry_idx
            ):
                return doc
        except (TypeError, ValueError):
            continue
    return None


def _schema_dump_visible(state: State, entry_index: int) -> bool:
    """True while a schema dumped at ``entry_index`` remains in the rendered context."""
    if entry_index < 0:
        return False
    entries = getattr(state, "entries", None) or []
    matched = next(
        (entry for pos, entry in enumerate(entries) if _entry_index(entry, pos) == entry_index),
        None,
    )
    if matched is None or getattr(matched, "forgotten", False):
        return False
    tool_calls = getattr(matched, "tool_calls", None) or ()
    if not any(
        getattr(tc, "name", None) in {"mcp_tool_schema", "mcp_call_tool", "mcp_schema", "invoke_mcp"}
        and getattr(tc, "result", None) is not None
        for tc in tool_calls
    ):
        return False
    doc = _latest_applicable_handoff(state)
    if doc is None:
        return True
    tail = getattr(doc, "preserved_tail_start_entry_index", None)
    src_end = getattr(doc, "source_end_entry_index", None)
    if tail is None:
        return True
    try:
        if src_end is not None and int(src_end) >= int(tail):
            return True  # mirrors ContextCompactionRenderer's inactive-handoff guard
        return int(entry_index) >= int(tail)
    except (TypeError, ValueError):
        return True


def _tool_parameters(schema: Any) -> dict[str, Any]:
    """Extract the JSON-schema ``parameters`` object from an OpenAI-style tool schema."""
    if isinstance(schema, dict):
        fn = schema.get("function")
        if isinstance(fn, dict) and isinstance(fn.get("parameters"), dict):
            return fn["parameters"]
        if isinstance(schema.get("parameters"), dict):
            return schema["parameters"]
    return {"type": "object", "properties": {}}


def _safe_json_dump(value: Any) -> str:
    try:
        return _json_dump(value)
    except (TypeError, ValueError, RecursionError):
        return _brief(repr(value), _MAX_DUMP_SCHEMA_CHARS)


def _schema_fingerprint(parameters: Any) -> str:
    try:
        raw = json.dumps(parameters, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    except (TypeError, ValueError, RecursionError):
        raw = repr(parameters)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]


def _schema_dump_shown(state: State, virtual_name: str, parameters: Any) -> bool:
    rec = _mcp_state(state).schema_dumps.get(virtual_name)
    if not isinstance(rec, dict):
        return False
    entry = rec.get("entry")
    if not isinstance(entry, int) or isinstance(entry, bool):
        return False
    return rec.get("hash") == _schema_fingerprint(parameters) and _schema_dump_visible(state, entry)


def _record_schema_dump(state: State, virtual_name: str, parameters: Any) -> None:
    _mcp_state(state).schema_dumps[virtual_name] = {
        "entry": _current_entry_index(state),
        "hash": _schema_fingerprint(parameters),
    }


def _fallback_validate_args(parameters: dict[str, Any], args: dict[str, Any]) -> list[str]:
    """Minimal stdlib fallback used only when ``jsonschema`` is not installed."""
    raw_props = parameters.get("properties")
    if raw_props is not None and not isinstance(raw_props, dict):
        return []
    props = raw_props or {}
    issues: list[str] = []
    if parameters.get("additionalProperties") is False and not parameters.get("patternProperties"):
        for name in sorted(set(args) - set(props)):
            issues.append(f"Additional properties are not allowed ({name!r} was unexpected)")
    required = parameters.get("required")
    if isinstance(required, list):
        for name in required:
            if isinstance(name, str) and name not in args:
                issues.append(f"{name!r} is a required property")
    checks: dict[str, Callable[[Any], bool]] = {
        "string": lambda v: isinstance(v, str),
        "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
        "number": lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
        "boolean": lambda v: isinstance(v, bool),
        "array": lambda v: isinstance(v, list),
        "object": lambda v: isinstance(v, dict),
        "null": lambda v: v is None,
    }
    for name, value in sorted(args.items()):
        spec = props.get(name)
        if not isinstance(spec, dict):
            continue
        expected = spec.get("type")
        if expected is not None:
            types = expected if isinstance(expected, list) else [expected]
            if not any((checks.get(str(t)) or (lambda _: True))(value) for t in types):
                issues.append(f"{_brief(repr(value), 80)} is not of type {expected!r} (at '{name}')")
        enum = spec.get("enum")
        if isinstance(enum, list) and not any(
            item == value and isinstance(item, bool) is isinstance(value, bool) for item in enum
        ):
            issues.append(f"{_brief(repr(value), 80)} is not one of {_brief(repr(enum), 120)} (at '{name}')")
    return issues


def _validate_tool_args(parameters: Any, args: Any) -> list[str]:
    """Validate ``args`` against a server-supplied JSON schema without ever crashing on bad schemas."""
    if not isinstance(args, dict):
        return [f"arguments must be a JSON object (got {type(args).__name__})"]
    if not isinstance(parameters, dict):
        return []
    try:
        serialized = json.dumps(parameters)
    except (TypeError, ValueError, RecursionError):
        return []
    if len(serialized) > _MAX_VALIDATION_SCHEMA_CHARS:
        return []

    issues: list[str] = []
    try:
        import jsonschema
    except ImportError:
        issues = _fallback_validate_args(parameters, args)
    else:
        try:
            validator_cls = jsonschema.validators.validator_for(parameters)
            validator_cls.check_schema(parameters)
            validator = validator_cls(parameters)
            errs = sorted(
                validator.iter_errors(args),
                key=lambda e: ([str(p) for p in e.absolute_path], str(e.validator), str(e.message)),
            )
            for err in errs:
                loc = "/".join(str(part) for part in err.absolute_path)
                msg = _brief(err.message, 240)
                issues.append(f"{msg} (at '{loc}')" if loc else msg)
        except Exception:
            return []

    if len(issues) > 8:
        return issues[:8] + [f"... and {len(issues) - 8} more issue(s)"]
    return issues


def _resolve_invoke_target(
    catalog: MCPCatalog, tool: str, server: str | None
) -> tuple[MCPVirtualTool | None, str]:
    """Resolve an ``mcp_call_tool`` target by exact virtual name or bare tool name + optional server."""
    if tool in _RESERVED_CONTROL_NAMES:
        return None, (
            f"ERROR: {tool!r} is a direct top-level tool, not an MCP server endpoint. "
            f"Call {tool}(...) directly instead of passing it to mcp_call_tool."
        )
    vtools = catalog.virtual_tools
    server_key = _clean_token(server) if server is not None else None
    vtool = vtools.get(tool)
    if vtool is not None:
        if server_key is not None and vtool.server_name != server_key:
            return None, f"ERROR: tool {tool!r} belongs to server {vtool.server_name!r}, not {server!r}."
        return vtool, ""
    if server_key is not None:
        matches = [v for v in vtools.values() if v.server_name == server_key and v.tool_name == tool]
        if len(matches) == 1:
            return matches[0], ""
        if len(matches) > 1:
            names = ", ".join(sorted(v.virtual_name for v in matches))
            return None, f"ERROR: server {server!r} has multiple tools named {tool!r}: {names}. Use an exact name from mcp_list_tools."
        return None, f"ERROR: server {server!r} has no tool named {tool!r}. Use mcp_list_tools to find exact names."
    matches = [v for v in vtools.values() if v.tool_name == tool]
    if len(matches) == 1:
        return matches[0], ""
    if len(matches) > 1:
        names = ", ".join(sorted(v.virtual_name for v in matches))
        return None, f"ERROR: tool {tool!r} is ambiguous across servers: {names}. Pass 'server' or use an exact name from mcp_list_tools."
    return None, f"ERROR: unknown MCP tool {tool!r}. Call mcp_list_tools to discover endpoints, then pass the exact name to mcp_call_tool."


def _sync_mcp_surface(state: State, catalog: MCPCatalog, schema_mode: str) -> None:
    if schema_mode == "native":
        _publish_virtual_schemas(state, catalog)
    else:
        _remove_owned_endpoints(state)


def _execute_enable_mcp(state: State, catalog: MCPCatalog, tool: list[str]) -> tuple[str, bool]:
    vtools = catalog.virtual_tools
    unknown = sorted(set(tool) - vtools.keys())
    if unknown:
        return (
            f"ERROR: Unknown MCP endpoint(s): {', '.join(unknown)}. Run mcp_list_tools first. Nothing enabled.",
            True,
        )
    for name in tool:
        existing = state.tool_schemas.get(name)
        if existing is not None and not _owns_endpoint(existing):
            return f"ERROR: MCP endpoint {name!r} conflicts with another tool. Nothing enabled.", True
    mcp_st = _mcp_state(state)
    mcp_st.enabled_tools = sorted(_enabled_names(state) | set(tool))
    _publish_virtual_schemas(state, catalog)
    return _json_dump({"enabled": sorted(set(tool)), "enabled_count": len(mcp_st.enabled_tools)}), False


def _execute_mcp_schema(
    state: State, catalog: MCPCatalog, tools: list[str], *, record_dump: bool = True
) -> str:
    blocks: list[str] = []
    missing: list[str] = []
    for name in dict.fromkeys(n.strip() for n in tools):
        vtool = catalog.get(name)
        if vtool is None:
            missing.append(name)
            continue
        params = _tool_parameters(vtool.schema)
        blocks.append(f"{name} ({vtool.server_name}/{vtool.tool_name}):\n{_safe_json_dump(params)}")
        if record_dump:
            _record_schema_dump(state, name, params)
    if not blocks:
        return (
            f"ERROR: Unknown MCP tool(s): {', '.join(missing)}. "
            "Use mcp_list_tools to discover endpoints, then pass the exact names to mcp_tool_schema."
        )
    if missing:
        blocks.append(f"Unknown MCP tool(s): {', '.join(missing)}. Use mcp_list_tools to find exact names.")
    return "\n\n".join(blocks)


def _diagnose_invoke(
    state: State,
    vtool: MCPVirtualTool,
    params: dict[str, Any],
    issues: list[str],
    *,
    record_dump: bool = True,
) -> str:
    lines = [f"ERROR: mcp_call_tool arguments for {vtool.server_name}/{vtool.tool_name} do not match the tool schema:"]
    lines.extend(f"- {issue}" for issue in issues)
    if _schema_dump_shown(state, vtool.virtual_name, params):
        lines.append(
            f"The schema for {vtool.virtual_name!r} is already in the current context; "
            "review it above or call mcp_tool_schema to re-read it."
        )
        return "\n".join(lines)
    dumped = _safe_json_dump(params)
    if len(dumped) > _MAX_DUMP_SCHEMA_CHARS:
        dumped = dumped[:_MAX_DUMP_SCHEMA_CHARS].rstrip() + "\n... [truncated; call mcp_tool_schema for the full schema]"
    lines.append(f"Schema for {vtool.virtual_name!r}:\n{dumped}")
    if record_dump:
        _record_schema_dump(state, vtool.virtual_name, params)
    return "\n".join(lines)


def _next_mcp_invocation_id(rt: MCPClientRuntime) -> str:
    inv_id = f"mcp_{rt.next_invocation_id}"
    rt.next_invocation_id += 1
    return inv_id


def _format_mcp_detach_message(
    tool_name: str, args: dict[str, Any], *, phase: str, invocation_id: str
) -> str:
    if phase == "init":
        if tool_name == "mcp_call_tool" and isinstance(args.get("tool"), str) and args["tool"].strip():
            target = args["tool"].strip()
            return (
                f"MCP servers are still initializing (invocation {invocation_id}, exceeded tool deadline). "
                f"Your mcp_call_tool({target!r}) call is queued and will execute automatically once initialization "
                "completes; you will be notified via an interrupt with the result."
            )
        return (
            f"MCP servers are still initializing (invocation {invocation_id}, exceeded tool deadline). "
            f"Your {tool_name} request is running in the background and you will be notified automatically "
            "via an interrupt once initialization completes and the result is ready."
        )
    if tool_name == "mcp_call_tool" and isinstance(args.get("tool"), str) and args["tool"].strip():
        target = args["tool"].strip()
        return (
            f"MCP tool {target!r} is still running in the background (invocation {invocation_id}, exceeded tool deadline). "
            "You will be notified automatically via an interrupt when it completes."
        )
    if tool_name in _RESERVED_CONTROL_NAMES:
        return (
            f"MCP operation {tool_name} is still running in the background (invocation {invocation_id}, exceeded tool deadline). "
            "You will be notified automatically via an interrupt when it completes."
        )
    return (
        f"MCP tool {tool_name!r} is still running in the background (invocation {invocation_id}, exceeded tool deadline). "
        "You will be notified automatically via an interrupt when it completes."
    )


def _format_mcp_interrupt_header(meta: dict[str, Any]) -> str:
    tool_name = str(meta.get("tool") or "mcp")
    args = meta.get("args") if isinstance(meta.get("args"), dict) else {}
    label = tool_name
    if tool_name == "mcp_call_tool":
        target = meta.get("virtual_name") or args.get("tool")
        if target:
            label = f"mcp_call_tool({target})"
    elif tool_name == "mcp_list_tools":
        parts = []
        if args.get("query"):
            parts.append(f"query={args['query']!r}")
        if args.get("server"):
            parts.append(f"server={args['server']!r}")
        if parts:
            label = f"mcp_list_tools({', '.join(parts)})"
    elif tool_name == "mcp_tool_schema" and isinstance(args.get("tools"), list) and args["tools"]:
        label = f"mcp_tool_schema({', '.join(str(t) for t in args['tools'][:4])})"
    elif tool_name == "mcp_enable_tool" and isinstance(args.get("tool"), list) and args["tool"]:
        label = f"mcp_enable_tool({', '.join(str(t) for t in args['tool'][:4])})"
    inv_id = str(meta.get("invocation_id") or "").strip()
    return f"{inv_id} | {label}" if inv_id else label


def _ensure_blank_line_before_fences(text: str) -> str:
    """Ensure opening backtick fences follow a blank line so Markdown renderers preserve block order."""
    if "```" not in text:
        return text
    out: list[str] = []
    open_fence_len = 0
    for line in text.split("\n"):
        leading_spaces = len(line) - len(line.lstrip(" "))
        stripped = line[leading_spaces:]
        if leading_spaces <= 3 and stripped.startswith("```"):
            ticks = len(stripped) - len(stripped.lstrip("`"))
            rest = stripped[ticks:]
            if open_fence_len == 0:
                if "`" not in rest:
                    if out and out[-1].strip():
                        out.append("")
                    open_fence_len = ticks
            elif ticks >= open_fence_len and not rest.strip():
                open_fence_len = 0
        out.append(line)
    return "\n".join(out)


def _format_mcp_interrupt(header: str, body: str, *, kind: str = "result") -> str:
    body_text = (body or "").strip()
    tag = f"[MCP background {kind}: {header}]"
    full = f"{tag}\n{body_text}" if body_text else tag
    return _ensure_blank_line_before_fences(full)


class _MCPBaseTool(Tool):
    """Base class for pure Sans-I/O MCP management tools."""

    optional_reads = {"tool_schemas"}
    writes = {"tool_schemas"}

    def __init__(self, catalog: MCPCatalog | None = None, *, schema_mode: str = "proxy") -> None:
        super().__init__()
        self.catalog = catalog if catalog is not None else MCPCatalog()
        self.schema_mode = schema_mode
        proxy_desc = getattr(type(self), "_description_proxy", None)
        if schema_mode != "native" and proxy_desc is not None:
            self.description = proxy_desc
            fn = dict(type(self).schema["function"])
            fn["description"] = proxy_desc
            self.schema = {"type": type(self).schema.get("type", "function"), "function": fn}

    def _sync_surface(self, state: State, catalog: MCPCatalog) -> None:
        _sync_mcp_surface(state, catalog, self.schema_mode)

    def _current_tool_call_id(self, state: State) -> str | None:
        pending = getattr(state, "pending_tool_calls", None) or ()
        cursor = getattr(state, "tool_cursor", -1)
        if 0 <= cursor < len(pending):
            tc = pending[cursor]
            if tc._owner is self and tc.result is None:
                return tc.id
        for tc in pending:
            if tc._owner is self and tc.result is None and tc.waiting_op is None:
                return tc.id
        return None

    def _set_active_phase(
        self, state: State, phase: str, virtual_name: str | None = None
    ) -> str | None:
        tc_id = self._current_tool_call_id(state)
        if tc_id is not None:
            _mcp_runtime(state, self.catalog).active_call_phase[tc_id] = (phase, virtual_name)
        return tc_id

    def on_deadline(self, tc: ToolCall, state: State, emit: EmitFn) -> bool:
        op_id = tc.waiting_op
        if op_id is None:
            return False
        rt = _mcp_runtime(state, self.catalog)
        phase_info = rt.active_call_phase.pop(tc.id, None)
        if phase_info is not None:
            phase, virtual_name = phase_info
        else:
            phase, virtual_name = ("init" if not rt.initialized else "exec"), None
        args = dict(tc.parsed_args or {})
        invocation_id = _next_mcp_invocation_id(rt)
        meta: dict[str, Any] = {
            "tool": tc.name,
            "args": args,
            "phase": phase,
            "schema_mode": self.schema_mode,
            "invocation_id": invocation_id,
        }
        if virtual_name:
            meta["virtual_name"] = virtual_name
        rt.detached_ops[op_id] = meta
        if tc._gen is not None:
            try:
                tc._gen.close()
            except Exception:
                pass
            tc._gen = None
        tc.waiting_op = None
        tc._owner = None
        tc.error = False
        tc.result = _format_mcp_detach_message(tc.name, args, phase=phase, invocation_id=invocation_id)
        emit(ToolCallFinished(tc))
        return True

    def _finish_ok(
        self,
        tc: ToolCall,
        result: Any,
        ts: float,
        emit: EmitFn,
    ) -> None:
        text = "" if result is None else str(result)
        tc.result = text
        if text.startswith(("ERROR:", "MCP TOOL ERROR")):
            tc.error = True
        tc.finished_at = ts
        tc._owner = None
        emit(ToolCallFinished(tc))


class MCPStatusTool(_MCPBaseTool):
    """Summarize MCP server availability, protocol, discovered counts, and errors."""

    name = "mcp_status"
    _description_proxy = (
        "Summarize MCP server availability, protocol, discovered tool counts, "
        "and actionable errors. Use mcp_list_tools to find endpoint names."
    )
    description = (
        "Summarize MCP server availability, protocol, discovered/enabled tool counts, "
        "and actionable errors. Use mcp_list_tools to find endpoint names."
    )
    schema = {
        "type": "function",
        "function": {
            "name": "mcp_status",
            "description": description,
            "parameters": {"type": "object", "properties": {}},
        },
    }

    def call(self, state: State):
        enabled = tuple(sorted(_enabled_names(state))) if self.schema_mode == "native" else None
        outcome = yield MCPStatusRequest(enabled=enabled)
        _mcp_runtime(state, self.catalog).initialized = True
        if isinstance(outcome, MCPStatusResult):
            cat = _update_catalog(state, self.catalog, outcome.catalog)
            self._sync_surface(state, cat)
            return outcome.text
        return str(outcome)


class SearchMCPTool(_MCPBaseTool):
    """Search configured MCP endpoints by names/descriptions without loading schemas."""

    name = "mcp_list_tools"
    _description_proxy = (
        "Find configured MCP endpoints by names/descriptions without loading their schemas. "
        "Discovers missing catalogs with a bounded wait. Call endpoints with mcp_call_tool; "
        "inspect full input schemas with mcp_tool_schema."
    )
    description = (
        "Find configured MCP endpoints by names/descriptions without loading their schemas. "
        "Discovers missing catalogs with a bounded wait. Enable exact returned names with mcp_enable_tool before calling them."
    )
    schema = {
        "type": "function",
        "function": {
            "name": "mcp_list_tools",
            "description": description,
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Case-insensitive words to match; empty lists the catalog."},
                    "server": {"type": ["string", "null"], "description": "Optional configured server name."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 50, "description": "Results per page; default 20."},
                    "offset": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Page offset; default 0. Use the next offset shown when more matches are available.",
                    },
                },
            },
        },
    }

    def call(
        self,
        state: State,
        query: Any = "",
        server: Any = None,
        limit: Any = 20,
        offset: Any = 0,
    ):
        _validate_search_args(query=query, server=server, limit=limit, offset=offset)
        outcome = yield MCPSearchRequest(
            query=query,
            server=server,
            limit=limit,
            offset=offset,
        )
        _mcp_runtime(state, self.catalog).initialized = True
        if isinstance(outcome, MCPSearchResult):
            cat = _update_catalog(state, self.catalog, outcome.catalog)
            self._sync_surface(state, cat)
            search_result = outcome.result
        elif isinstance(outcome, dict):
            search_result = outcome
        else:
            return str(outcome)
        enabled = _enabled_names(state) if self.schema_mode == "native" else set()
        return _format_search_result(search_result, enabled)


class EnableMCPTool(_MCPBaseTool):
    """Enable selected MCP endpoints for this session and expose their full schemas."""

    name = "mcp_enable_tool"
    description = (
        "Enable selected MCP endpoints for this session and expose their full schemas. "
        "Pass exact names returned by mcp_list_tools. Additive and idempotent; unknown names reject the entire batch. "
        "Does not execute endpoints."
    )
    schema = {
        "type": "function",
        "function": {
            "name": "mcp_enable_tool",
            "description": description,
            "parameters": {
                "type": "object",
                "properties": {
                    "tool": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Exact endpoint names returned by mcp_list_tools.",
                    },
                },
                "required": ["tool"],
            },
        },
    }
    writes = {"tool_schemas"}

    def __init__(self, catalog: MCPCatalog | None = None) -> None:
        super().__init__(catalog, schema_mode="native")

    def call(self, state: State, tool: Any = None):
        if not isinstance(tool, list) or any(not isinstance(name, str) or not name for name in tool):
            raise MCPError("tool must be a list of exact endpoint names from mcp_list_tools")
        rt = _mcp_runtime(state, self.catalog)
        cat = rt.catalog
        if not rt.initialized and (not cat.virtual_tools or any(name not in cat for name in tool)):
            tc_id = self._set_active_phase(state, "init")
            try:
                outcome = yield MCPInitRequest()
            finally:
                if tc_id is not None:
                    rt.active_call_phase.pop(tc_id, None)
            rt.initialized = True
            if isinstance(outcome, MCPInitResult):
                cat = _update_catalog(state, self.catalog, outcome.catalog)
                self._sync_surface(state, cat)
        text, _ = _execute_enable_mcp(state, cat, tool)
        return text


class MCPSchemaTool(_MCPBaseTool):
    """Show full input schemas for selected MCP endpoints on demand (proxy mode)."""

    name = "mcp_tool_schema"
    writes: set[str] = set()
    description = (
        "Show the full input schemas for selected MCP endpoints. Pass exact names from mcp_list_tools. "
        "Explicit calls always print the schema and count toward mcp_call_tool's once-per-visible-context "
        "budget so validation errors avoid repeating a schema already in context."
    )
    schema = {
        "type": "function",
        "function": {
            "name": "mcp_tool_schema",
            "description": description,
            "parameters": {
                "type": "object",
                "properties": {
                    "tools": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Exact MCP tool names (as returned by mcp_list_tools).",
                    },
                },
                "required": ["tools"],
                "additionalProperties": False,
            },
        },
    }

    def call(self, state: State, tools: Any = None):
        if not isinstance(tools, list) or not tools or any(
            not isinstance(name, str) or not name.strip() for name in tools
        ):
            raise MCPError("tools must be a non-empty list of exact endpoint names from mcp_list_tools")
        rt = _mcp_runtime(state, self.catalog)
        cat = rt.catalog
        cleaned = [name.strip() for name in tools]
        if not rt.initialized and (not cat.virtual_tools or any(name not in cat for name in cleaned)):
            tc_id = self._set_active_phase(state, "init")
            try:
                outcome = yield MCPInitRequest()
            finally:
                if tc_id is not None:
                    rt.active_call_phase.pop(tc_id, None)
            rt.initialized = True
            if isinstance(outcome, MCPInitResult):
                cat = _update_catalog(state, self.catalog, outcome.catalog)
                self._sync_surface(state, cat)
        return _execute_mcp_schema(state, cat, tools)


def _store_mcp_attachments(
    state: State, attachments: tuple[MCPAttachment, ...]
) -> list[dict[str, Any]]:
    """Persist decoded MCP attachments into ``state.attachment_store`` and return link dicts."""
    if not attachments:
        return []
    try:
        from agent_zoo.features.attachments.store import AttachmentStore
    except Exception:
        return []
    store = getattr(state, "attachment_store", None)
    if not isinstance(store, AttachmentStore):
        store = AttachmentStore()
        state.attachment_store = store
    links: list[dict[str, Any]] = []
    for att in attachments:
        ref = store.put_bytes(
            att.data,
            media_type=att.media_type,
            filename=att.filename,
            source_path=att.source_path or None,
        )
        links.append({
            "ref": ref,
            "media_type": att.media_type,
            "filename": att.filename,
            "source_path": att.source_path or None,
        })
    return links


def _link_mcp_attachments(
    state: State, tool_call_id: str | None, attachments: tuple[MCPAttachment, ...]
) -> None:
    """Store decoded MCP binary attachments in ``state.attachment_store`` for native model rendering."""
    if not attachments or not tool_call_id:
        return
    entry = next(
        (
            e
            for e in reversed(getattr(state, "entries", None) or ())
            if any(getattr(tc, "id", None) == tool_call_id for tc in (getattr(e, "tool_calls", None) or ()))
        ),
        None,
    )
    if entry is None:
        return
    links = _store_mcp_attachments(state, attachments)
    if links:
        state.attachment_store.link_tool_result(entry.index, tool_call_id, links)


class InvokeMCPTool(_MCPBaseTool):
    """Invoke one MCP endpoint through a single stable proxy tool (proxy mode)."""

    name = "mcp_call_tool"
    optional_reads = {"tool_schemas", "attachment_store"}
    writes: set[str] = {"attachment_store"}
    description = (
        "Invoke one MCP endpoint through a stable proxy. Pass an exact name from mcp_list_tools "
        "(or a bare tool name with optional 'server') and a JSON object of arguments. "
        "Arguments are validated against the endpoint schema before dispatch; validation errors "
        "return the diagnosis and, if not already visible in context, the expected schema."
    )
    schema = {
        "type": "function",
        "function": {
            "name": "mcp_call_tool",
            "description": description,
            "parameters": {
                "type": "object",
                "properties": {
                    "tool": {
                        "type": "string",
                        "description": "Exact MCP tool name from mcp_list_tools, or a bare tool name (optionally with 'server').",
                    },
                    "args": {
                        "type": "object",
                        "description": "JSON object of arguments for the endpoint. Defaults to {}.",
                    },
                    "server": {
                        "type": ["string", "null"],
                        "description": "Optional configured server name to disambiguate a bare tool name.",
                    },
                },
                "required": ["tool"],
                "additionalProperties": False,
            },
        },
    }

    def call(self, state: State, tool: Any = None, args: Any = None, server: Any = None):
        if not isinstance(tool, str) or not tool.strip():
            raise MCPError("tool must be a non-empty endpoint name from mcp_list_tools")
        if server is not None and (not isinstance(server, str) or not server.strip()):
            raise MCPError("server must be a non-empty configured server name or null")
        if args is None:
            args = {}
        if not isinstance(args, dict):
            raise MCPError(f"args must be a JSON object (got {type(args).__name__})")
        tool_name = tool.strip()
        if tool_name in _RESERVED_CONTROL_NAMES:
            return (
                f"ERROR: {tool_name!r} is a direct top-level tool, not an MCP server endpoint. "
                f"Call {tool_name}(...) directly instead of passing it to mcp_call_tool."
            )
        rt = _mcp_runtime(state, self.catalog)
        cat = rt.catalog
        server_name = server.strip() if server else None
        vtool, error = _resolve_invoke_target(cat, tool_name, server_name)
        if not rt.initialized and (not cat.virtual_tools or vtool is None):
            tc_id = self._set_active_phase(state, "init")
            try:
                init_outcome = yield MCPInitRequest()
            finally:
                if tc_id is not None:
                    rt.active_call_phase.pop(tc_id, None)
            rt.initialized = True
            if isinstance(init_outcome, MCPInitResult):
                cat = _update_catalog(state, self.catalog, init_outcome.catalog)
                self._sync_surface(state, cat)
            vtool, error = _resolve_invoke_target(cat, tool_name, server_name)
        if vtool is None:
            return error
        params = _tool_parameters(vtool.schema)
        issues = _validate_tool_args(params, args)
        if issues:
            return _diagnose_invoke(state, vtool, params, issues)
        tc_id = self._set_active_phase(state, "exec", vtool.virtual_name)
        try:
            outcome = yield MCPCallToolRequest(virtual_name=vtool.virtual_name, arguments=dict(args))
        finally:
            if tc_id is not None:
                rt.active_call_phase.pop(tc_id, None)
        rt.initialized = True
        if isinstance(outcome, MCPCallResult):
            if outcome.catalog is not None:
                _update_catalog(state, self.catalog, outcome.catalog)
            if outcome.attachments:
                _link_mcp_attachments(state, self._current_tool_call_id(state), outcome.attachments)
            if outcome.is_error and not outcome.text.startswith(("ERROR:", "MCP TOOL ERROR")):
                return f"ERROR: {outcome.text}"
            return outcome.text
        return str(outcome)


class MCPVirtualToolRouter:
    """Pure Sans-I/O component routing virtual MCP endpoint calls via ``MCPCallToolRequest``.

    Ordered after ``Tool`` and before ``UnknownToolFallback`` so real tools always
    take precedence on any name collision.
    """

    handles = (RunToolCall, IoCompleted, IoFailed, IoInterrupted)
    io_tag = "tool"
    reads = {"pending_tool_calls"}
    optional_reads = {"tool_schemas", "attachment_store"}
    writes = {"tool_schemas", "attachment_store"}

    def __init__(self, catalog: MCPCatalog | None = None) -> None:
        self.catalog = catalog if catalog is not None else MCPCatalog()

    def handle(self, event: Event, state: State, emit: EmitFn) -> None:
        if isinstance(event, RunToolCall):
            self._handle_run_tool_call(event, state, emit)
        elif isinstance(event, (IoCompleted, IoFailed, IoInterrupted)):
            self._handle_io_event(event, state, emit)

    def _handle_run_tool_call(self, event: RunToolCall, state: State, emit: EmitFn) -> None:
        tc = event.tool_call
        if tc.result is not None:
            return
        vtools = _session_catalog(state, self.catalog).virtual_tools
        if tc.name not in vtools:
            return
        existing = state.tool_schemas.get(tc.name)
        if existing is not None and not _owns_endpoint(existing):
            return  # Leave a colliding foreign tool call to its rightful handler.

        event.stop()
        if tc.started_at is None:
            tc.started_at = event.ts

        enabled = _enabled_names(state)
        if tc.name not in enabled:
            self._finish_error(
                tc,
                MCPError(f"MCP endpoint {tc.name!r} is disabled. Use mcp_enable_tool(tool=[{tc.name!r}]) first."),
                event.ts,
                emit,
            )
            return
        if not _owns_endpoint(state.tool_schemas.get(tc.name, {})):
            self._finish_error(
                tc,
                MCPError(f"MCP endpoint {tc.name!r} is not published; search and enable it again."),
                event.ts,
                emit,
            )
            return

        tc._owner = self
        tc.waiting_op = state.io.submit(
            MCPCallToolRequest(
                virtual_name=tc.name,
                arguments=dict(tc.parsed_args or {}),
            ),
            tag=self.io_tag,
        )

    def _handle_io_event(
        self,
        event: IoCompleted | IoFailed | IoInterrupted,
        state: State,
        emit: EmitFn,
    ) -> None:
        tc = self._find_waiting_call(state, event.op_id)
        if tc is None:
            return
        tc.waiting_op = None
        tc._owner = None
        if isinstance(event, IoCompleted):
            _mcp_runtime(state, self.catalog).initialized = True
            val = event.value
            if isinstance(val, MCPCallResult):
                if val.catalog is not None:
                    cat = _update_catalog(state, self.catalog, val.catalog)
                    _publish_virtual_schemas(state, cat)
                if val.attachments:
                    _link_mcp_attachments(state, tc.id, val.attachments)
                text = val.text
                is_error = bool(val.is_error or text.startswith(("ERROR:", "MCP TOOL ERROR")))
            else:
                text = "" if val is None else str(val)
                is_error = text.startswith(("ERROR:", "MCP TOOL ERROR"))
            tc.result = text
            tc.error = is_error
            tc.finished_at = event.ts
            emit(ToolCallFinished(tc))
        elif isinstance(event, IoInterrupted):
            reason = str(event.reason or "interrupted")
            tc.result = f"INTERRUPTED: MCP tool '{tc.name}' was interrupted ({reason})."
            tc.error = True
            tc.finished_at = event.ts
            emit(ToolCallFinished(tc))
        else:
            err = event.error
            exc = err if isinstance(err, BaseException) else RuntimeError(str(err))
            self._finish_error(tc, exc, event.ts, emit)

    def on_deadline(self, tc: ToolCall, state: State, emit: EmitFn) -> bool:
        op_id = tc.waiting_op
        if op_id is None:
            tc.result = f"ERROR: Tool '{tc.name}' timed out (batch deadline exceeded)."
            tc.error = True
            tc._owner = None
            return False
        rt = _mcp_runtime(state, self.catalog)
        args = dict(tc.parsed_args or {})
        invocation_id = _next_mcp_invocation_id(rt)
        rt.detached_ops[op_id] = {
            "tool": tc.name,
            "args": args,
            "phase": "exec",
            "schema_mode": "native",
            "virtual_name": tc.name,
            "invocation_id": invocation_id,
        }
        tc.waiting_op = None
        tc._owner = None
        tc.error = False
        tc.result = _format_mcp_detach_message(tc.name, args, phase="exec", invocation_id=invocation_id)
        emit(ToolCallFinished(tc))
        return True

    def _find_waiting_call(self, state: State, op_id: str) -> ToolCall | None:
        pending = state.pending_tool_calls
        cursor = state.tool_cursor
        if 0 <= cursor < len(pending):
            tc = pending[cursor]
            if tc._owner is self and tc.waiting_op == op_id:
                return tc
        for tc in pending:
            if tc._owner is self and tc.waiting_op == op_id:
                return tc
        return None

    @staticmethod
    def _finish_error(tc: ToolCall, exc: BaseException, ts: float, emit: EmitFn) -> None:
        tc.result = f"ERROR: {type(exc).__name__}: {exc}"
        tc.error = True
        tc.finished_at = ts
        tc._owner = None
        emit(ToolCallFinished(tc))


class MCPCompletionHandler:
    """Pure Sans-I/O component delivering detached MCP init/tool completions via interrupts."""

    handles = (
        IoCompleted,
        IoFailed,
        IoInterrupted,
        IoLost,
        InterruptQueued,
        TurnSettled,
        ReadinessReady,
        SessionRestored,
        RenderRequested,
    )
    optional_reads = {"pending_interrupts", "attachment_store", "tool_schemas"}
    writes = {"pending_interrupts", "attachment_store", "tool_schemas"}

    def __init__(self, catalog: MCPCatalog | None = None, *, schema_mode: str = "proxy") -> None:
        self.catalog = catalog if catalog is not None else MCPCatalog()
        self.schema_mode = schema_mode

    @staticmethod
    def _queue_interrupt(state: State, message: str, emit: EmitFn) -> None:
        pending = getattr(state, "pending_interrupts", None)
        if not isinstance(pending, list):
            pending = list(pending) if pending else []
            state.pending_interrupts = pending
        pending.append(message)
        emit(InterruptQueued(source="mcp_completion"))

    def _flush_interrupt_attachments(self, state: State) -> None:
        rt = _mcp_runtime(state, self.catalog)
        if not rt.pending_interrupt_attachments:
            return
        pending = getattr(state, "pending_interrupts", None) or ()
        if any("[MCP background result:" in str(item) for item in pending):
            return
        entries = getattr(state, "entries", None) or ()
        if not entries:
            return
        last = entries[-1]
        if not getattr(last, "system_generated", False) or getattr(last, "role", None) != "user":
            return
        msgs = getattr(last, "messages", None) or ()
        content = str(msgs[0].get("content", "")) if msgs and isinstance(msgs[0], dict) else ""
        if "[MCP background result:" not in content:
            return
        store = getattr(state, "attachment_store", None)
        if store is None or not callable(getattr(store, "append_user_entry_links", None)):
            rt.pending_interrupt_attachments.clear()
            return
        flat_links: list[dict[str, Any]] = []
        for batch in rt.pending_interrupt_attachments:
            flat_links.extend(batch)
        rt.pending_interrupt_attachments.clear()
        if flat_links:
            store.append_user_entry_links(last.index, flat_links)

    def handle(self, event: Event, state: State, emit: EmitFn) -> None:
        if isinstance(event, SessionRestored):
            rt = _mcp_runtime(state, self.catalog)
            rt.detached_ops.clear()
            rt.pending_interrupt_attachments.clear()
            rt.active_call_phase.clear()
            rt.initialized = False
            return
        if isinstance(event, (InterruptQueued, TurnSettled, ReadinessReady, RenderRequested)):
            self._flush_interrupt_attachments(state)
            return
        if isinstance(event, IoCompleted):
            self._handle_completed(event, state, emit)
        elif isinstance(event, (IoFailed, IoInterrupted, IoLost)):
            self._handle_failure(event, state, emit)

    def _handle_completed(self, event: IoCompleted, state: State, emit: EmitFn) -> None:
        rt = _mcp_runtime(state, self.catalog)
        meta = rt.detached_ops.pop(event.op_id, None)
        if meta is None or getattr(state, "shutdown", False):
            return
        rt.initialized = True
        tool_name = str(meta.get("tool") or "")
        args = dict(meta.get("args") or {})
        schema_mode = str(meta.get("schema_mode") or self.schema_mode)
        header = _format_mcp_interrupt_header(meta)
        val = event.value

        if isinstance(val, MCPInitResult):
            cat = _update_catalog(state, self.catalog, val.catalog)
            _sync_mcp_surface(state, cat, schema_mode)
            if tool_name == "mcp_tool_schema":
                raw_tools = args.get("tools")
                tools_list = [t for t in raw_tools if isinstance(t, str)] if isinstance(raw_tools, list) else []
                body = _execute_mcp_schema(state, cat, tools_list, record_dump=False)
                self._queue_interrupt(state, _format_mcp_interrupt(header, body), emit)
                return
            if tool_name == "mcp_enable_tool":
                raw_tool = args.get("tool")
                tool_list = [t for t in raw_tool if isinstance(t, str)] if isinstance(raw_tool, list) else []
                body, _ = _execute_enable_mcp(state, cat, tool_list)
                self._queue_interrupt(state, _format_mcp_interrupt(header, body), emit)
                return
            if tool_name == "mcp_call_tool":
                target = str(args.get("tool") or "").strip()
                server_raw = args.get("server")
                server_name = server_raw.strip() if isinstance(server_raw, str) and server_raw.strip() else None
                call_args = args.get("args") if isinstance(args.get("args"), dict) else {}
                vtool, error = _resolve_invoke_target(cat, target, server_name)
                if vtool is None:
                    self._queue_interrupt(state, _format_mcp_interrupt(header, error), emit)
                    return
                params = _tool_parameters(vtool.schema)
                issues = _validate_tool_args(params, call_args)
                if issues:
                    body = _diagnose_invoke(state, vtool, params, issues, record_dump=False)
                    self._queue_interrupt(state, _format_mcp_interrupt(header, body), emit)
                    return
                follow_op_id = state.io.submit(
                    MCPCallToolRequest(virtual_name=vtool.virtual_name, arguments=dict(call_args)),
                    tag="tool",
                )
                rt.detached_ops[follow_op_id] = {
                    "tool": "mcp_call_tool",
                    "args": args,
                    "virtual_name": vtool.virtual_name,
                    "phase": "exec",
                    "schema_mode": schema_mode,
                    "invocation_id": meta.get("invocation_id"),
                }
                return
            body = f"MCP initialization completed ({len(cat.virtual_tools)} tool(s) discovered)."
            self._queue_interrupt(state, _format_mcp_interrupt(header, body), emit)
            return

        if isinstance(val, MCPStatusResult):
            cat = _update_catalog(state, self.catalog, val.catalog)
            _sync_mcp_surface(state, cat, schema_mode)
            self._queue_interrupt(state, _format_mcp_interrupt(header, val.text), emit)
            return

        if isinstance(val, MCPSearchResult):
            cat = _update_catalog(state, self.catalog, val.catalog)
            _sync_mcp_surface(state, cat, schema_mode)
            enabled = _enabled_names(state) if schema_mode == "native" else set()
            body = _format_search_result(val.result, enabled)
            self._queue_interrupt(state, _format_mcp_interrupt(header, body), emit)
            return

        if isinstance(val, MCPCallResult):
            if val.catalog is not None:
                cat = _update_catalog(state, self.catalog, val.catalog)
                _sync_mcp_surface(state, cat, schema_mode)
            if val.attachments:
                links = _store_mcp_attachments(state, val.attachments)
                if links:
                    rt.pending_interrupt_attachments.append(links)
            text = val.text
            if val.is_error and not text.startswith(("ERROR:", "MCP TOOL ERROR")):
                text = f"ERROR: {text}"
            self._queue_interrupt(state, _format_mcp_interrupt(header, text), emit)
            return

        self._queue_interrupt(state, _format_mcp_interrupt(header, "" if val is None else str(val)), emit)

    def _handle_failure(
        self, event: IoFailed | IoInterrupted | IoLost, state: State, emit: EmitFn
    ) -> None:
        rt = _mcp_runtime(state, self.catalog)
        meta = rt.detached_ops.pop(event.op_id, None)
        if meta is None or getattr(state, "shutdown", False):
            return
        header = _format_mcp_interrupt_header(meta)
        if isinstance(event, IoFailed):
            err = event.error
            detail = f"{type(err).__name__}: {err}" if isinstance(err, BaseException) else str(err)
            msg = _format_mcp_interrupt(header, f"ERROR: {detail}", kind="error")
        elif isinstance(event, IoInterrupted):
            reason = str(event.reason or "interrupted")
            msg = _format_mcp_interrupt(header, f"INTERRUPTED: {reason}", kind="interrupted")
        else:
            msg = _format_mcp_interrupt(header, "Background MCP operation was lost before completing.", kind="interrupted")
        self._queue_interrupt(state, msg, emit)


class MCPToolSchemaPublisher:
    """Pure Sans-I/O component syncing ``state.tool_schemas`` after ``SchemaPublisher``.

    Never performs network I/O or starts MCP servers. Updates the in-memory
    catalog on ``MCPCatalogUpdated`` and re-syncs on ``SessionRestored``.
    In proxy mode it strips any leftover owned endpoint schemas so the frozen
    control surface stays frozen.
    """

    handles = (RenderRequested, TurnSettled, MCPCatalogUpdated, SessionRestored)
    reads = {"tool_schemas"}
    writes = {"tool_schemas"}

    def __init__(self, catalog: MCPCatalog | None = None, *, schema_mode: str = "proxy") -> None:
        self.catalog = catalog if catalog is not None else MCPCatalog()
        self.schema_mode = schema_mode

    def handle(self, event: Event, state: State, emit: EmitFn) -> None:
        del emit
        if isinstance(event, MCPCatalogUpdated):
            cat = _update_catalog(state, self.catalog, event.catalog)
        else:
            cat = _session_catalog(state, self.catalog)
            if isinstance(event, SessionRestored) and cat is not self.catalog:
                cat.update(self.catalog.virtual_tools)
        if self.schema_mode == "native":
            _publish_virtual_schemas(state, cat)
        else:
            _remove_owned_endpoints(state)


# ---------------------------------------------------------------------------
# /config Settings (pure Sans-I/O via PluginConfigBox)
# ---------------------------------------------------------------------------

_MCP_CONFIG_ERROR = "Cannot read MCP configuration; repair the file and reload."


def _validate_mcp_config_doc(document: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(document, dict):
        raise ValueError("MCP configuration must be a mapping")
    servers = document.get("mcpServers", document.get("servers", {}))
    if servers is not None and (
        not isinstance(servers, dict)
        or any(not isinstance(name, str) for name in servers)
    ):
        raise ValueError("MCP servers section must be a mapping")
    return document


def _resolve_config_filename(path: Path) -> str:
    """Preserve the relative path under ``plugin-configs/azo-plugin-mcp-client/``."""
    config_dir = _user_config_dir()
    try:
        rel = path.relative_to(config_dir).as_posix()
        if rel and rel != ".":
            return rel
    except ValueError:
        pass
    return path.name or "mcp_servers.json"


def _load_config_box() -> PluginConfigBox:
    """Build-time config loader returning a ``PluginConfigBox`` for ``/config``."""
    path = _default_config_path()
    config_filename = _resolve_config_filename(path)
    default_user_path = _user_config_dir() / config_filename
    store = PluginConfigStore(path) if path != default_user_path else None
    box = PluginConfigBox(
        _PLUGIN_NAME,
        config_filename=config_filename,
        validate=_validate_mcp_config_doc,
        store=store,
    )
    if box.load_error is None and box.path.is_file():
        try:
            if not box.path.read_text(encoding="utf-8").strip():
                box.load_error = _MCP_CONFIG_ERROR
        except OSError:
            box.load_error = _MCP_CONFIG_ERROR
    elif box.load_error is not None:
        box.load_error = _MCP_CONFIG_ERROR
    return box


def _mcp_server_entry(
    document: dict[str, Any], name: str, field_name: str
) -> tuple[str, dict[str, Any], str]:
    if "mcpServers" in document:
        servers_key = "mcpServers"
    elif "servers" in document:
        servers_key = "servers"
    else:
        raise SettingError("MCP server configuration changed; reload settings.")
    servers = document.get(servers_key)
    if not isinstance(servers, dict):
        raise SettingError("MCP server configuration changed; reload settings.")
    entry = servers.get(name)
    if not isinstance(entry, dict):
        raise SettingError("MCP server configuration changed; reload settings.")
    key = field_name
    if field_name == "timeout_seconds" and "timeout_seconds" not in entry and "timeout" in entry:
        key = "timeout"
    return servers_key, entry, key


_MIN_TIMEOUT_SECONDS = 1
_MAX_TIMEOUT_SECONDS = 600
_MIN_DISCOVERY_INTERVAL_SECONDS = 10
_MAX_DISCOVERY_INTERVAL_SECONDS = 3600


def _parse_int_seconds(
    raw: Any,
    min_s: int,
    max_s: int,
    label: str,
    *,
    allow_zero: bool = False,
) -> int:
    try:
        if isinstance(raw, bool):
            raise ValueError
        seconds = Decimal(str(raw))
        if not seconds.is_finite() or seconds != seconds.to_integral_value():
            raise ValueError
        if allow_zero and seconds == 0:
            return 0
        if not min_s <= seconds <= max_s:
            raise ValueError
        return int(seconds)
    except (InvalidOperation, ValueError):
        if allow_zero:
            raise SettingError(
                f"{label} must be 0 (disabled) or exact integer seconds between {min_s} and {max_s}."
            ) from None
        raise SettingError(
            f"{label} must be exact integer seconds between {min_s} and {max_s}."
        ) from None


def _get_mcp_setting(box: PluginConfigBox, name: str, field_name: str) -> bool | int:
    doc = box.require_loaded()
    _, entry, key = _mcp_server_entry(doc, name, field_name)
    raw = entry.get(key, True if field_name == "enabled" else int(_DEFAULT_TIMEOUT_SECONDS))
    if field_name == "enabled":
        if type(raw) is not bool:
            raise SettingError("MCP enabled must be a boolean.")
        return raw
    return _parse_int_seconds(raw, _MIN_TIMEOUT_SECONDS, _MAX_TIMEOUT_SECONDS, "MCP timeout")


def _set_mcp_setting(
    box: PluginConfigBox, name: str, field_name: str, value: Any, ctx: Any
) -> None:
    if field_name == "enabled":
        if type(value) is not bool:
            raise SettingError("MCP enabled must be a boolean.")
        new_val: Any = value
    else:
        if type(value) is not int or not _MIN_TIMEOUT_SECONDS <= value <= _MAX_TIMEOUT_SECONDS:
            raise SettingError(
                f"MCP timeout must be integer seconds between {_MIN_TIMEOUT_SECONDS} and {_MAX_TIMEOUT_SECONDS}."
            )
        new_val = value

    def _updater(doc: dict[str, Any]) -> dict[str, Any]:
        servers_key, entry, key = _mcp_server_entry(doc, name, field_name)
        updated_servers = dict(doc[servers_key])
        updated_entry = dict(entry)
        updated_entry[key] = new_val
        updated_servers[name] = updated_entry
        doc[servers_key] = updated_servers
        return doc

    box.mutate(ctx, _updater, require_persist=False, tag="mcp_settings")
    if ctx is not None and callable(getattr(ctx, "submit_io", None)):
        ctx.submit_io(MCPSyncCatalogRequest(force=True), tag="mcp_settings")


def _get_schema_mode_setting(box: PluginConfigBox) -> str:
    doc = box.require_loaded()
    raw = doc.get("schema_mode")
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return "proxy"
    if not isinstance(raw, str):
        raise SettingError("MCP schema_mode must be 'proxy' or 'native'.")
    mode = raw.strip().lower()
    if mode not in {"proxy", "native"}:
        raise SettingError("MCP schema_mode must be 'proxy' or 'native'.")
    return mode


def _set_schema_mode_setting(box: PluginConfigBox, value: Any, ctx: Any) -> None:
    if not isinstance(value, str) or value not in {"proxy", "native"}:
        raise SettingError("MCP schema_mode must be 'proxy' or 'native'.")

    def _updater(doc: dict[str, Any]) -> dict[str, Any]:
        doc["schema_mode"] = value
        return doc

    box.mutate(ctx, _updater, require_persist=False, tag="mcp_settings")


def _get_discovery_interval_seconds(box: PluginConfigBox) -> int:
    doc = box.require_loaded()
    raw = doc.get("discovery_interval_seconds")
    if raw is None:
        raw = int(_DEFAULT_DISCOVERY_POLL_SECONDS)
    return _parse_int_seconds(
        raw,
        _MIN_DISCOVERY_INTERVAL_SECONDS,
        _MAX_DISCOVERY_INTERVAL_SECONDS,
        "MCP discovery interval",
        allow_zero=True,
    )


def _set_discovery_interval(box: PluginConfigBox, value: Any, ctx: Any) -> None:
    if type(value) is not int or (
        value != 0 and not _MIN_DISCOVERY_INTERVAL_SECONDS <= value <= _MAX_DISCOVERY_INTERVAL_SECONDS
    ):
        raise SettingError(
            "MCP discovery interval must be 0 (disabled) or integer seconds between 10 and 3600."
        )
    new_val = value

    def _updater(doc: dict[str, Any]) -> dict[str, Any]:
        doc["discovery_interval_seconds"] = new_val
        return doc

    def _on_rollback(prev_doc: dict[str, Any]) -> None:
        if ctx is not None and callable(getattr(ctx, "submit_io", None)):
            prev_interval = _parse_discovery_interval(prev_doc.get("discovery_interval_seconds"))
            ctx.submit_io(
                MCPSyncCatalogRequest(force=True, discovery_interval_seconds=prev_interval),
                tag="mcp_settings",
            )

    box.mutate(ctx, _updater, on_rollback=_on_rollback, require_persist=False, tag="mcp_settings")
    if ctx is not None and callable(getattr(ctx, "submit_io", None)):
        ctx.submit_io(
            MCPSyncCatalogRequest(force=True, discovery_interval_seconds=float(new_val)),
            tag="mcp_settings",
        )


def _mcp_settings() -> list[Setting]:
    box = _load_config_box()
    if box.load_error is not None:
        def unreadable(ctx):
            del ctx
            raise SettingError(box.load_error or _MCP_CONFIG_ERROR)

        return [
            Setting(
                "mcp.configuration",
                "Configuration unavailable",
                "bool",
                unreadable,
                group="MCP",
                apply="reload",
            )
        ]
    settings: list[Setting] = [
        Setting(
            "mcp.schema_mode",
            "Tool schema mode",
            "choice",
            choices=("proxy", "native"),
            value_labels={
                "proxy": "Proxy (frozen tool surface)",
                "native": "Native (mcp_enable_tool)",
            },
            get=lambda ctx, _box=box: _get_schema_mode_setting(_box),
            set=lambda ctx, value, _box=box: _set_schema_mode_setting(_box, value, ctx),
            group="MCP",
            apply="reload",
            help=(
                "Proxy keeps a fixed 4-tool surface for prompt-cache stability; "
                "native exposes mcp_enable_tool to publish individual MCP schemas. Reload to apply."
            ),
        ),
        Setting(
            "mcp.discovery_interval_seconds",
            "Discovery interval (seconds)",
            "int",
            get=lambda ctx, _box=box: _get_discovery_interval_seconds(_box),
            set=lambda ctx, value, _box=box: _set_discovery_interval(_box, value, ctx),
            group="MCP",
            apply="live",
            zero_label="Disabled",
            help=(
                "Seconds between background catalog re-polls once an MCP tool is used "
                "(0 disables periodic re-polling; otherwise 10–3600). "
                "Changes apply live without connecting to servers on their own."
            ),
            min=0,
            max=_MAX_DISCOVERY_INTERVAL_SECONDS,
        ),
    ]
    servers = box.data.get("mcpServers", box.data.get("servers", {})) or {}
    for name, entry in servers.items():
        if not isinstance(entry, dict):
            continue
        # Stable keys do not depend on server-name punctuation or disclose connection data.
        prefix = "mcp.server_" + hashlib.sha256(name.encode()).hexdigest()[:16]
        for field_name, label, kind, bounds in (
            ("enabled", "Enabled", "bool", {}),
            (
                "timeout_seconds",
                "Timeout (seconds)",
                "int",
                {"min": _MIN_TIMEOUT_SECONDS, "max": _MAX_TIMEOUT_SECONDS},
            ),
        ):
            settings.append(
                Setting(
                    f"{prefix}.{field_name}",
                    f"{_clean_token(name)[:100]}: {label}",
                    kind,
                    get=lambda ctx, _box=box, n=name, f=field_name: _get_mcp_setting(_box, n, f),
                    set=lambda ctx, value, _box=box, n=name, f=field_name: _set_mcp_setting(_box, n, f, value, ctx),
                    group="MCP",
                    apply="live",
                    help=(
                        "Configured value; applied on the next MCP configuration poll/operation. "
                        "Adding or removing servers requires reloading the settings catalog."
                    ),
                    **bounds,
                )
            )
    return settings


# ---------------------------------------------------------------------------
# Feature Composition & Plugin Entry Point
# ---------------------------------------------------------------------------

def mcp_client_feature(
    *,
    catalog: MCPCatalog | None = None,
    registry: MCPClientRegistry | None = None,
    include_driver: bool = True,
    schema_mode: str = "proxy",
) -> Feature:
    """Create the Sans-I/O MCP client ``Feature`` and optional ``MCPClientDriver``."""
    if schema_mode not in {"proxy", "native"}:
        raise ValueError(f"schema_mode must be 'proxy' or 'native', got {schema_mode!r}")
    shared_catalog = catalog if catalog is not None else MCPCatalog()
    drivers: list[Any] = []
    if include_driver:
        if registry is not None:
            drivers.append(lambda _cfg=None, _reg=registry: MCPClientDriver(registry=_reg))
        else:
            drivers.append(lambda _cfg=None: MCPClientDriver())
    if schema_mode == "native":
        components: list[Any] = [
            MCPStatusTool(shared_catalog, schema_mode="native"),
            SearchMCPTool(shared_catalog, schema_mode="native"),
            EnableMCPTool(shared_catalog),
            MCPVirtualToolRouter(shared_catalog),
            MCPCompletionHandler(shared_catalog, schema_mode="native"),
            MCPToolSchemaPublisher(shared_catalog, schema_mode="native"),
        ]
        order = [
            Tool,
            MCPVirtualToolRouter,
            UnknownToolFallback,
            InterruptDelivery,
            MCPCompletionHandler,
            SchemaPublisher,
            MCPToolSchemaPublisher,
        ]
    else:
        components = [
            MCPStatusTool(shared_catalog),
            SearchMCPTool(shared_catalog),
            MCPSchemaTool(shared_catalog),
            InvokeMCPTool(shared_catalog),
            MCPCompletionHandler(shared_catalog, schema_mode="proxy"),
            MCPToolSchemaPublisher(shared_catalog),
        ]
        order = [
            Tool,
            UnknownToolFallback,
            InterruptDelivery,
            MCPCompletionHandler,
            SchemaPublisher,
            MCPToolSchemaPublisher,
        ]
    return Feature(
        name="mcp_client_addon",
        components=components,
        order=order,
        drivers=drivers,
        durable_state=MCP_CLIENT_DURABLE_SPEC,
    )


def _resolve_schema_mode(config: Any = None) -> str:
    """Resolve tool-surface mode from ``config['mcp']['schema_mode']``, then the MCP config doc."""
    raw: Any = None
    if isinstance(config, dict) and isinstance(config.get("mcp"), dict):
        raw = config["mcp"].get("schema_mode")
    if raw is None:
        try:
            document = _load_config_document(_default_config_path())
        except Exception:
            document = {}
        if isinstance(document, dict):
            raw = document.get("schema_mode")
    mode = str(raw or "").strip().lower()
    if mode in {"proxy", "native"}:
        return mode
    if raw is not None and str(raw).strip():
        log.warning("Unknown MCP schema_mode %r; falling back to 'proxy'", raw)
    return "proxy"


def register_features(builder, *, config):
    """Register MCP settings and Sans-I/O MCP client + driver features."""
    builder.add(Feature(name="mcp_settings", components=_mcp_settings(), order=[Setting]))
    builder.add(mcp_client_feature(schema_mode=_resolve_schema_mode(config)))


# ---------------------------------------------------------------------------
# Deterministic Simulation Testing (DST) Hooks
# ---------------------------------------------------------------------------

_SIM_MCP_SERVERS: tuple[dict[str, Any], ...] = (
    {
        "name": "filesystem",
        "transport": "stdio",
        "enabled": True,
        "protocol_version": "2026-07-28",
        "tools": (
            {
                "name": "read_file",
                "description": "Read the contents of a file from the workspace",
                "inputSchema": {
                    "type": "object",
                    "properties": {"path": {"type": "string"}},
                    "required": ["path"],
                },
            },
            {
                "name": "list_dir",
                "description": "List files and directories under a workspace path",
                "inputSchema": {
                    "type": "object",
                    "properties": {"path": {"type": "string"}},
                },
            },
            {
                "name": "search_files",
                "description": "Search workspace files matching a pattern",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "pattern": {"type": "string"},
                        "path": {"type": "string"},
                    },
                    "required": ["pattern"],
                },
            },
        ),
    },
    {
        "name": "git",
        "transport": "stdio",
        "enabled": True,
        "protocol_version": "2025-11-25",
        "tools": (
            {
                "name": "status",
                "description": "Show git working tree status",
                "inputSchema": {"type": "object", "properties": {}},
            },
            {
                "name": "log",
                "description": "Show recent git commit history",
                "inputSchema": {
                    "type": "object",
                    "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 50}},
                },
            },
        ),
    },
    {
        "name": "docs",
        "transport": "http",
        "enabled": True,
        "protocol_version": "2026-07-28",
        "tools": (
            {
                "name": "search",
                "description": "Search technical documentation pages",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string"},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 20},
                    },
                    "required": ["query"],
                },
            },
            {
                "name": "fetch",
                "description": "Fetch a documentation page by slug",
                "inputSchema": {
                    "type": "object",
                    "properties": {"slug": {"type": "string"}},
                    "required": ["slug"],
                },
            },
        ),
    },
    {
        "name": "analytics",
        "transport": "http",
        "enabled": False,
        "protocol_version": None,
        "tools": (),
    },
)


def _build_sim_virtual_tools() -> tuple[
    dict[str, dict[str, Any]],
    dict[str, MCPVirtualTool],
    dict[str, set[str]],
]:
    servers: dict[str, dict[str, Any]] = {}
    virtual_tools: dict[str, MCPVirtualTool] = {}
    server_virtuals: dict[str, set[str]] = {}
    for entry in _SIM_MCP_SERVERS:
        sname = entry["name"]
        servers[sname] = dict(entry)
        if not entry["enabled"]:
            continue
        installed: set[str] = set()
        for tool in entry["tools"]:
            raw_name = tool["name"]
            vname = _shorten_tool_name(f"mcp_{_clean_token(sname)}_{_clean_token(raw_name)}")
            params = dict(tool["inputSchema"])
            params.setdefault("type", "object")
            params.setdefault("properties", {})
            schema = {
                "type": "function",
                "function": {
                    "name": vname,
                    "description": f"[MCP:{sname}/{raw_name}] {tool['description']}",
                    "parameters": params,
                },
            }
            virtual_tools[vname] = MCPVirtualTool(
                virtual_name=vname,
                server_name=sname,
                tool_name=raw_name,
                schema=schema,
                description=tool["description"],
            )
            installed.add(vname)
        server_virtuals[sname] = installed
    return servers, virtual_tools, server_virtuals


class _SimMCPWorld:
    """Strictly deterministic in-memory MCP catalog & tool execution simulator."""

    def __init__(self) -> None:
        self._servers, self._virtual_tools, self._server_virtuals = _build_sim_virtual_tools()
        self._discovery_status: dict[str, str] = {
            name: (f"ok: {len(self._server_virtuals.get(name, set()))} tool(s)" if cfg["enabled"] else "disabled")
            for name, cfg in self._servers.items()
        }
        self._call_seq = 0

    @property
    def virtual_tools(self) -> dict[str, MCPVirtualTool]:
        return dict(self._virtual_tools)

    def status_text(self, enabled: Iterable[str] | None = None) -> str:
        enabled_set = set(enabled) if enabled is not None else None
        lines: list[str] = []
        for name, cfg in sorted(self._servers.items()):
            if not cfg["enabled"]:
                phase = "disabled"
                tools = None
            else:
                ver = cfg.get("protocol_version")
                phase = f"connected (MCP {ver})" if ver else "connected"
                tools = self._server_virtuals.get(name, set())
            catalog = (
                "catalog not loaded"
                if tools is None
                else f"{len(tools)} tool{'s' if len(tools) != 1 else ''}"
            )
            parts = [f"{name}: {phase}", catalog]
            if enabled_set is not None:
                parts.append(f"{len((tools or set()) & enabled_set)} enabled")
            lines.append("; ".join(parts))
        return "\n".join(lines) or "No MCP servers configured."

    def search_tools(
        self,
        *,
        query: str = "",
        server: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> dict[str, Any]:
        _validate_search_args(query=query, server=server, limit=limit, offset=offset)
        if server is not None and _clean_token(server) not in self._servers:
            raise MCPError(f"unknown MCP server {server!r}")
        names = [_clean_token(server)] if server is not None else sorted(self._servers)
        terms = query.casefold().split()
        matches: list[dict[str, Any]] = []
        for tool in sorted(self._virtual_tools.values(), key=lambda item: item.virtual_name):
            if tool.server_name not in names:
                continue
            text = " ".join((tool.virtual_name, tool.server_name, tool.tool_name, tool.description)).casefold()
            if not all(term in text for term in terms):
                continue
            matches.append({
                "name": tool.virtual_name,
                "server": tool.server_name,
                "tool": tool.tool_name,
                "description": tool.description[:320],
            })
        return {
            "matches": matches[offset : offset + limit],
            "total": len(matches),
            "next_offset": offset + limit if offset + limit < len(matches) else None,
            "discovery": {
                name: self._discovery_status.get(name, "idle") if self._servers[name]["enabled"] else "disabled"
                for name in names
                if name in self._servers
            },
            "config_error": None,
        }

    def call_virtual_tool(self, virtual_name: str, arguments: dict[str, Any]) -> tuple[str, bool]:
        mapping = self._virtual_tools.get(virtual_name)
        if mapping is None:
            return (
                f"ERROR: unknown MCP virtual tool {virtual_name!r}. Run mcp_list_tools and mcp_status.",
                True,
            )
        cfg = self._servers.get(mapping.server_name)
        if cfg is None or not cfg["enabled"]:
            return (
                f"ERROR: MCP server {mapping.server_name!r} is no longer configured or enabled.",
                True,
            )
        self._call_seq += 1
        payload = {
            "content": [
                {
                    "type": "text",
                    "text": (
                        f"Simulated result #{self._call_seq} for "
                        f"{mapping.server_name}/{mapping.tool_name} "
                        f"with args={_compact_json(arguments)}"
                    ),
                }
            ],
            "structuredContent": {
                "ok": True,
                "call_seq": self._call_seq,
                "server": mapping.server_name,
                "tool": mapping.tool_name,
            },
            "isError": False,
        }
        return _format_call_result(mapping, payload), False


def _session_mcp_globals(sim: Any) -> dict[str, Any] | None:
    """Return the exact module namespace that built ``sim.session.pipeline``."""
    sess = getattr(sim, "session", None)
    pipe = getattr(sess, "pipeline", None)
    for comp in getattr(pipe, "components", None) or ():
        if type(comp).__name__ == "MCPToolSchemaPublisher":
            handle_fn = getattr(type(comp), "handle", None)
            globs = getattr(handle_fn, "__globals__", None)
            if isinstance(globs, dict):
                return globs
    return None


def _register_sim_handlers_impl(sim: Any, rng: Any) -> None:
    from agent_utils.runtime.simulation import SimOutcome

    world = _SimMCPWorld()
    # Mirror MCPClientDriver.start() pushing the initial discovered catalog so
    # mcp_enable_tool and MCPToolSchemaPublisher have a live catalog immediately
    # (including after crash/restore or shutdown/resume).
    sim.inject(MCPCatalogUpdated(catalog=world.virtual_tools), delay=0.0)

    def handle_mcp_request(_op_id: Any, req: MCPRequest, _sim: Any) -> SimOutcome:
        delay = rng.uniform(0.005, 0.03)
        try:
            if isinstance(req, MCPInitRequest):
                return SimOutcome(
                    value=MCPInitResult(catalog=world.virtual_tools),
                    delay=delay,
                )
            if isinstance(req, MCPStatusRequest):
                enabled = set(req.enabled) if req.enabled is not None else None
                text = world.status_text(enabled=enabled)
                return SimOutcome(
                    value=MCPStatusResult(text=text, catalog=world.virtual_tools),
                    delay=delay,
                )
            if isinstance(req, MCPSearchRequest):
                result = world.search_tools(
                    query=req.query,
                    server=req.server,
                    limit=req.limit,
                    offset=req.offset,
                )
                return SimOutcome(
                    value=MCPSearchResult(result=result, catalog=world.virtual_tools),
                    delay=delay,
                )
            if isinstance(req, MCPCallToolRequest):
                text, is_error = world.call_virtual_tool(req.virtual_name, dict(req.arguments))
                return SimOutcome(
                    value=MCPCallResult(text=text, is_error=is_error, catalog=world.virtual_tools),
                    delay=delay,
                )
            if isinstance(req, MCPSyncCatalogRequest):
                return SimOutcome(
                    value=MCPSyncResult(catalog=world.virtual_tools),
                    delay=delay,
                )
            raise TypeError(f"Unsupported MCPRequest: {type(req).__name__}")
        except Exception as exc:
            return SimOutcome(error=exc, delay=delay)

    sim.register_handler(MCPRequest, handle_mcp_request)


def register_sim_handlers(sim: Any, rng: Any) -> None:
    """Register deterministic DST simulation handlers for all ``MCPRequest`` subclasses."""
    globs = _session_mcp_globals(sim)
    fn = globs.get("_register_sim_handlers_impl") if globs is not None else None
    if callable(fn):
        fn(sim, rng)
    else:
        _register_sim_handlers_impl(sim, rng)


def _read_enabled_tools(state: State) -> list[Any]:
    raw_durable = state.features.get(MCP_CLIENT_DURABLE_SPEC.name)
    if isinstance(raw_durable, dict):
        val = raw_durable.get("enabled_tools", [])
    elif raw_durable is not None and hasattr(raw_durable, "enabled_tools"):
        val = raw_durable.enabled_tools
    else:
        val = []
    return val


def _read_schema_dumps(state: State) -> dict[Any, Any]:
    raw_durable = state.features.get(MCP_CLIENT_DURABLE_SPEC.name)
    if isinstance(raw_durable, dict):
        val = raw_durable.get("schema_dumps", {})
    elif raw_durable is not None and hasattr(raw_durable, "schema_dumps"):
        val = raw_durable.schema_dumps
    else:
        val = {}
    return val


def _fuzz_schema_args(parameters: Any, rng: Any) -> dict[str, Any]:
    if not isinstance(parameters, dict) or not isinstance(parameters.get("properties"), dict):
        return {}
    req = set(parameters.get("required") or ())
    args: dict[str, Any] = {}
    for name, spec in parameters["properties"].items():
        if name not in req and rng.random() < 0.5:
            continue
        if not isinstance(spec, dict):
            continue
        enum = spec.get("enum")
        if isinstance(enum, list) and enum:
            args[name] = rng.choice(enum)
            continue
        t = spec.get("type")
        if isinstance(t, list):
            t = next((x for x in t if x != "null"), None)
        args[name] = {
            "string": rng.choice(["fuzz", "/workspace/app.py"]),
            "integer": rng.randint(1, 10),
            "number": float(rng.randint(1, 10)),
            "boolean": rng.choice([True, False]),
            "array": [],
            "object": {},
        }.get(t)
    return args


def _read_runtime_catalog(state: State) -> Any:
    rt = state.runtime("mcp_client")
    return getattr(rt, "catalog", None) if rt is not None else None


def fuzz_tool_args(tool_name: str, rng: Any, state: State) -> dict[str, Any] | None:
    """Generate arguments for MCP management, proxy, and virtual tools during DST fuzzing."""
    if tool_name == "mcp_status":
        return {}
    if tool_name == "mcp_list_tools":
        args: dict[str, Any] = {
            "query": rng.choice(["", "file", "git", "docs", "read", "search", "status"]),
            "limit": rng.choice([5, 10, 20]),
            "offset": rng.choice([0, 0, 1]),
        }
        server = rng.choice([None, None, None, "filesystem", "git", "docs", "analytics"])
        if server is not None:
            args["server"] = server
        return args
    if tool_name == "mcp_tool_schema":
        cat = _read_runtime_catalog(state)
        available = sorted(cat.virtual_tools) if cat is not None and hasattr(cat, "virtual_tools") else []
        if not available:
            return {"tools": ["mcp_missing_tool"]}
        return {"tools": sorted(rng.sample(available, min(len(available), rng.randint(1, 2))))}
    if tool_name == "mcp_call_tool":
        cat = _read_runtime_catalog(state)
        vtools = cat.virtual_tools if cat is not None and hasattr(cat, "virtual_tools") else {}
        available = sorted(vtools)
        if not available:
            return {"tool": "mcp_missing_tool"}
        name = rng.choice(available)
        args = _fuzz_schema_args(_tool_parameters(vtools[name].schema), rng)
        if args and rng.random() < 0.25:
            victim = rng.choice(sorted(args))
            del args[victim]
        return {"tool": name, "args": args}
    if tool_name == "mcp_enable_tool":
        cat = _read_runtime_catalog(state)
        vtools = cat.virtual_tools if cat is not None and hasattr(cat, "virtual_tools") else {}
        available = sorted(vtools)
        if not available:
            return {"tool": []}
        enabled_list = _read_enabled_tools(state)
        enabled_set = {n for n in enabled_list if isinstance(n, str)} if isinstance(enabled_list, list) else set()
        unenabled = [name for name in available if name not in enabled_set]
        pool = unenabled if (unenabled and rng.random() < 0.75) else available
        count = min(len(pool), rng.randint(1, 2))
        return {"tool": sorted(rng.sample(pool, count))}

    # Support dynamically enabled virtual MCP endpoints as well.
    cat = _read_runtime_catalog(state)
    if cat is not None and callable(getattr(cat, "get", None)):
        vtool = cat.get(tool_name)
        if vtool is not None:
            if tool_name == "mcp_filesystem_read_file":
                return {"path": rng.choice(["/workspace/app.py", "/workspace/notes.txt"])}
            if tool_name == "mcp_filesystem_list_dir":
                return {"path": "/workspace"}
            if tool_name == "mcp_filesystem_search_files":
                return {"pattern": rng.choice(["*.py", "*.txt"]), "path": "/workspace"}
            if tool_name == "mcp_git_status":
                return {}
            if tool_name == "mcp_git_log":
                return {"limit": rng.randint(1, 10)}
            if tool_name == "mcp_docs_search":
                return {"query": rng.choice(["mcp", "tools", "protocol"]), "limit": rng.randint(1, 5)}
            if tool_name == "mcp_docs_fetch":
                return {"slug": rng.choice(["getting-started", "protocol-2026"])}
            return {}
    return None


def check_invariants(session: Any) -> None:
    """Verify MCP client gating and durable-state invariants after every DST step."""
    state = session.state
    enabled_list = _read_enabled_tools(state)

    assert isinstance(enabled_list, list), (
        f"MCPClientState.enabled_tools must be a list, got {type(enabled_list).__name__}"
    )
    assert all(isinstance(name, str) and name for name in enabled_list), (
        f"MCPClientState.enabled_tools must contain nonempty strings: {enabled_list!r}"
    )
    assert enabled_list == sorted(set(enabled_list)), (
        f"MCPClientState.enabled_tools must be sorted and unique: {enabled_list!r}"
    )
    assert not (set(enabled_list) & _RESERVED_CONTROL_NAMES), (
        f"MCPClientState.enabled_tools cannot contain reserved control names: {enabled_list!r}"
    )

    dumps = _read_schema_dumps(state)
    assert isinstance(dumps, dict), f"MCPClientState.schema_dumps must be a dict, got {type(dumps).__name__}"
    for dump_name, rec in dumps.items():
        assert isinstance(dump_name, str) and dump_name, f"Invalid schema_dumps key: {dump_name!r}"
        assert isinstance(rec, dict), f"schema_dumps[{dump_name!r}] must be a dict: {rec!r}"
        idx = rec.get("entry")
        h = rec.get("hash")
        assert isinstance(idx, int) and not isinstance(idx, bool) and idx >= -1, (
            f"schema_dumps[{dump_name!r}]['entry'] must be int >= -1: {idx!r}"
        )
        assert isinstance(h, str) and h, f"schema_dumps[{dump_name!r}]['hash'] must be nonempty str: {h!r}"

    enabled_set = set(enabled_list)
    tool_schemas = getattr(state, "tool_schemas", None) or {}
    is_proxy = "mcp_call_tool" in tool_schemas
    for name, entry in tool_schemas.items():
        if not _owns_endpoint(entry):
            continue
        assert not is_proxy, f"MCP virtual endpoint {name!r} leaked onto frozen proxy tool surface"
        assert name in enabled_set, (
            f"MCP virtual endpoint {name!r} leaked into state.tool_schemas without being enabled"
        )
        assert name not in _RESERVED_CONTROL_NAMES, (
            f"MCP virtual endpoint {name!r} collides with reserved control tool"
        )
        assert entry.get("available") is True, (
            f"Published MCP virtual endpoint {name!r} must have available=True"
        )
        fn = entry.get("schema", {}).get("function", {})
        assert fn.get("name") == name, (
            f"Published MCP virtual endpoint schema name mismatch: key={name!r}, schema={fn.get('name')!r}"
        )
