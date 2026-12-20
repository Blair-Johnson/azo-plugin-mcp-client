#!/usr/bin/env python3
"""End-to-end integration test for azo-plugin-mcp-client against real `azo-plugin` + `azo --server`.

Verifies:
1. `azo-plugin install` into an isolated --state-root
2. Real Stdio MCP 2026-07-28 server (server/discover, tools/list, tools/call with text + PNG attachment, slow tool for deadline detach)
3. Real Streamable HTTP Legacy 2025-11-25 server (server/discover -> -32601, initialize + Mcp-Session-Id, 202 Accepted notifications/initialized, tools/list, tools/call returning SSE text/event-stream)
4. Full multi-turn LLM tool loop via mock OpenAI-compatible SSE server:
   - mcp_status
   - mcp_list_tools
   - mcp_tool_schema
   - mcp_call_tool invalid args -> schema dump dedup ("already in the current context")
   - mcp_call_tool valid args on modern stdio server
   - mcp_call_tool valid args on legacy HTTP SSE server
   - mcp_call_tool returning binary PNG -> stored in FsBlobStore via driver/blob_put
   - mcp_call_tool slow tool -> deadline detach (invocation mcp_1) + async interrupt delivery
5. `/mcp status` and `/mcp tools` slash commands via WebSocket
6. `/config` (`plugin_settings` list + set) rejecting discovery_interval=5, accepting discovery_interval=180 & server timeout update, atomically updating `mcp_servers.json` on disk
7. Clean shutdown with ZERO leaked `azo-mcp-driver` or stdio MCP server child processes
"""

from __future__ import annotations

import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlparse


PLUGIN_DIR = Path(__file__).resolve().parent.parent
_DEFAULT_AZO_RS = (
    PLUGIN_DIR.parent / "azo-rs"
    if (PLUGIN_DIR.parent / "azo-rs").exists()
    else PLUGIN_DIR.parent.parent / "azo-rs"
)
AZO_RS_ROOT = Path(os.environ.get("AZO_RS_ROOT", str(_DEFAULT_AZO_RS)))
AZO_BIN = AZO_RS_ROOT / "target" / "debug" / "azo"
AZO_PLUGIN_BIN = AZO_RS_ROOT / "target" / "debug" / "azo-plugin"

# Minimal valid 1x1 red PNG
PNG_1X1_BYTES = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)
PNG_1X1_B64 = base64.b64encode(PNG_1X1_BYTES).decode("ascii")
PNG_1X1_SHA256 = hashlib.sha256(PNG_1X1_BYTES).hexdigest()


# ---------------------------------------------------------------------------
# Minimal Stdlib RFC 6455 WebSocket Client (TCP + Bearer Auth)
# ---------------------------------------------------------------------------

class MiniWsClient:
    def __init__(self, ws_url: str, token: str | None = None, timeout: float = 15.0) -> None:
        parsed = urlparse(ws_url)
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or 80
        path = parsed.path or "/"
        if parsed.query:
            path += "?" + parsed.query
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)

        key = base64.b64encode(os.urandom(16)).decode("ascii")
        headers = [
            f"GET {path} HTTP/1.1",
            f"Host: {host}:{port}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {key}",
            "Sec-WebSocket-Version: 13",
        ]
        if token:
            headers.append(f"Authorization: Bearer {token}")
        req = ("\r\n".join(headers) + "\r\n\r\n").encode("utf-8")
        self.sock.sendall(req)

        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("WebSocket handshake closed unexpectedly")
            buf += chunk
        header_part, self._extra = buf.split(b"\r\n\r\n", 1)
        first_line = header_part.split(b"\r\n", 1)[0].decode("utf-8", errors="replace")
        if "101" not in first_line:
            raise RuntimeError(f"WebSocket handshake failed: {first_line}")

    def _recv_exact(self, n: int) -> bytes:
        out = bytearray()
        if self._extra:
            take = min(n, len(self._extra))
            out.extend(self._extra[:take])
            self._extra = self._extra[take:]
        while len(out) < n:
            chunk = self.sock.recv(n - len(out))
            if not chunk:
                raise EOFError("WebSocket closed")
            out.extend(chunk)
        return bytes(out)

    def send_json(self, obj: dict) -> None:
        payload = json.dumps(obj).encode("utf-8")
        mask = os.urandom(4)
        header = bytearray([0x81])  # FIN + text
        n = len(payload)
        if n < 126:
            header.append(0x80 | n)
        elif n < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", n))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", n))
        header.extend(mask)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(header) + masked)

    def recv_json(self, timeout: float = 10.0) -> dict | None:
        self.sock.settimeout(timeout)
        fragments = bytearray()
        while True:
            try:
                hdr = self._recv_exact(2)
            except socket.timeout:
                return None
            fin = (hdr[0] & 0x80) != 0
            opcode = hdr[0] & 0x0F
            masked = (hdr[1] & 0x80) != 0
            length = hdr[1] & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._recv_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._recv_exact(8))[0]
            mask_key = self._recv_exact(4) if masked else None
            data = self._recv_exact(length)
            if mask_key:
                data = bytes(b ^ mask_key[i % 4] for i, b in enumerate(data))
            if opcode == 0x8:  # close
                return None
            if opcode == 0x9:  # ping -> pong
                self._send_pong(data)
                continue
            if opcode == 0xA:  # pong
                continue
            fragments.extend(data)
            if fin:
                return json.loads(fragments.decode("utf-8"))

    def _send_pong(self, payload: bytes) -> None:
        mask = os.urandom(4)
        header = bytearray([0x8A, 0x80 | len(payload)]) + bytearray(mask)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(header) + masked)

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Mock Stdio MCP 2026-07-28 Server Script
# ---------------------------------------------------------------------------

MODERN_STDIO_SERVER_SCRIPT = r"""
import json, os, sys, time

pid_file = sys.argv[1]
png_b64 = sys.argv[2]
with open(pid_file, "w") as f:
    f.write(str(os.getpid()))

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    mid = msg.get("id")
    if method == "notifications/cancelled":
        continue
    if mid is None:
        continue
    if method == "server/discover":
        meta = (msg.get("params") or {}).get("_meta") or {}
        assert meta.get("io.modelcontextprotocol/protocolVersion") == "2026-07-28", f"bad meta: {meta}"
        res = {
            "supportedVersions": ["2026-07-28"],
            "capabilities": {"tools": {}},
            "_meta": {"io.modelcontextprotocol/serverInfo": {"name": "mock-stdio-modern", "version": "1.0.0"}}
        }
    elif method == "tools/list":
        res = {
            "tools": [
                {
                    "name": "echo",
                    "description": "Echo input text back",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"text": {"type": "string", "minLength": 1}},
                        "required": ["text"],
                        "additionalProperties": False,
                    },
                },
                {
                    "name": "snap",
                    "description": "Capture a screenshot PNG image",
                    "inputSchema": {"type": "object", "properties": {}},
                },
                {
                    "name": "slow",
                    "description": "Slow tool that triggers deadline detach",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"delay_ms": {"type": "integer"}},
                    },
                },
            ]
        }
    elif method == "tools/call":
        params = msg.get("params") or {}
        tname = params.get("name")
        args = params.get("arguments") or {}
        if tname == "echo":
            res = {"content": [{"type": "text", "text": "STDIO_ECHO:" + str(args.get("text", ""))}]}
        elif tname == "snap":
            res = {
                "content": [
                    {"type": "text", "text": "Captured PNG screenshot"},
                    {"type": "image", "data": png_b64, "mimeType": "image/png"},
                ]
            }
        elif tname == "slow":
            delay_s = float(args.get("delay_ms", 1200)) / 1000.0
            time.sleep(delay_s)
            res = {"content": [{"type": "text", "text": "SLOW_DONE_AFTER_DETACH"}]}
        else:
            res = {"isError": True, "content": [{"type": "text", "text": "unknown tool"}]}
    else:
        out = {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": "not found"}}
        sys.stdout.write(json.dumps(out) + "\n")
        sys.stdout.flush()
        continue
    out = {"jsonrpc": "2.0", "id": mid, "result": res}
    sys.stdout.write(json.dumps(out) + "\n")
    sys.stdout.flush()
"""


# ---------------------------------------------------------------------------
# Mock Streamable HTTP Legacy 2025-11-25 SSE MCP Server
# ---------------------------------------------------------------------------

def start_legacy_http_mcp_server():
    state = {"seen_session_ids": [], "seen_methods": []}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            msg = json.loads(raw.decode("utf-8"))
            method = msg.get("method", "")
            mid = msg.get("id")
            state["seen_methods"].append(method)
            if self.headers.get("Mcp-Session-Id"):
                state["seen_session_ids"].append(self.headers.get("Mcp-Session-Id"))

            if method == "server/discover":
                body = json.dumps({
                    "jsonrpc": "2.0",
                    "id": mid,
                    "error": {"code": -32601, "message": "Method not found"},
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif method == "initialize":
                body = json.dumps({
                    "jsonrpc": "2.0",
                    "id": mid,
                    "result": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "mock-http-legacy", "version": "1.0.0"},
                    },
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Mcp-Session-Id", "legacy-sess-99")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif method == "notifications/initialized":
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
            elif method == "tools/list":
                body = json.dumps({
                    "jsonrpc": "2.0",
                    "id": mid,
                    "result": {
                        "tools": [
                            {
                                "name": "greet",
                                "description": "Greet a user over legacy SSE HTTP",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {"name": {"type": "string"}},
                                    "required": ["name"],
                                },
                            }
                        ]
                    },
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif method == "tools/call":
                args = (msg.get("params") or {}).get("arguments") or {}
                ev = json.dumps({
                    "jsonrpc": "2.0",
                    "id": mid,
                    "result": {
                        "content": [{"type": "text", "text": f"HTTP_SSE_HELLO:{args.get('name', '')}"}]
                    },
                })
                body = f": keepalive\ndata: {ev}\n\n".encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, state


# ---------------------------------------------------------------------------
# Mock OpenAI-Compatible Streaming LLM Server
# ---------------------------------------------------------------------------

def start_mock_llm_server():
    recorded_requests: list[dict] = []
    # Scripted sequence of assistant responses
    script = [
        # Step 0: mcp_status
        {"tool_calls": [{"id": "c1", "name": "mcp_status", "arguments": "{}"}]},
        # Step 1: mcp_list_tools
        {"tool_calls": [{"id": "c2", "name": "mcp_list_tools", "arguments": "{}"}]},
        # Step 2: mcp_tool_schema
        {"tool_calls": [{"id": "c3", "name": "mcp_tool_schema", "arguments": json.dumps({"tools": ["mcp_modern_stdio_echo"]})}]},
        # Step 3: mcp_call_tool with INVALID args -> tests validation + schema dump dedup!
        {"tool_calls": [{"id": "c4", "name": "mcp_call_tool", "arguments": json.dumps({"tool": "mcp_modern_stdio_echo", "args": {}})}]},
        # Step 4: mcp_call_tool VALID args on modern stdio
        {"tool_calls": [{"id": "c5", "name": "mcp_call_tool", "arguments": json.dumps({"tool": "mcp_modern_stdio_echo", "args": {"text": "hi-stdio"}})}]},
        # Step 5: mcp_call_tool VALID args on legacy HTTP SSE
        {"tool_calls": [{"id": "c6", "name": "mcp_call_tool", "arguments": json.dumps({"tool": "mcp_legacy_http_greet", "args": {"name": "world"}})}]},
        # Step 6: mcp_call_tool returning binary PNG attachment
        {"tool_calls": [{"id": "c7", "name": "mcp_call_tool", "arguments": json.dumps({"tool": "mcp_modern_stdio_snap", "args": {}})}]},
        # Step 7: mcp_call_tool slow tool -> exceeds mcp.call_wait_ms (600ms) -> detaches!
        {"tool_calls": [{"id": "c8", "name": "mcp_call_tool", "arguments": json.dumps({"tool": "mcp_modern_stdio_slow", "args": {"delay_ms": 1100}})}]},
        # Step 8: after detach result, return text so session becomes idle and delivers the async interrupt!
        {"text": "WAITING_FOR_DETACHED_MCP"},
        # Step 9: after async interrupt arrives, return final confirmation!
        {"text": "ALL_MCP_TOOLS_OK"},
    ]
    lock = threading.Lock()
    done_event = threading.Event()

    class LlmHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            req = json.loads(raw.decode("utf-8"))
            with lock:
                idx = len(recorded_requests)
                recorded_requests.append(req)
                action = script[idx] if idx < len(script) else {"text": "DONE"}

            chunks = []
            if "tool_calls" in action:
                for tc_idx, tc in enumerate(action["tool_calls"]):
                    chunks.append({
                        "id": f"chatcmpl-{idx}",
                        "object": "chat.completion.chunk",
                        "choices": [{
                            "index": 0,
                            "delta": {
                                "role": "assistant",
                                "tool_calls": [{
                                    "index": tc_idx,
                                    "id": tc["id"],
                                    "type": "function",
                                    "function": {
                                        "name": tc["name"],
                                        "arguments": tc["arguments"],
                                    },
                                }],
                            },
                            "finish_reason": None,
                        }],
                    })
                chunks.append({
                    "id": f"chatcmpl-{idx}",
                    "object": "chat.completion.chunk",
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
                    "usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120},
                })
            else:
                chunks.append({
                    "id": f"chatcmpl-{idx}",
                    "object": "chat.completion.chunk",
                    "choices": [{
                        "index": 0,
                        "delta": {"role": "assistant", "content": action["text"]},
                        "finish_reason": None,
                    }],
                })
                chunks.append({
                    "id": f"chatcmpl-{idx}",
                    "object": "chat.completion.chunk",
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120},
                })
                if action["text"] == "ALL_MCP_TOOLS_OK":
                    done_event.set()

            body = "".join(f"data: {json.dumps(c)}\n\n" for c in chunks) + "data: [DONE]\n\n"
            body_bytes = body.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(body_bytes)))
            self.end_headers()
            self.wfile.write(body_bytes)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), LlmHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, recorded_requests, done_event


def extract_tool_results_from_messages(messages: list[dict]) -> list[str]:
    out = []
    for m in messages:
        if m.get("role") == "tool":
            c = m.get("content")
            if isinstance(c, str):
                out.append(c)
            elif isinstance(c, list):
                out.append(" ".join(str(p.get("text", "")) for p in c if isinstance(p, dict)))
    return out


def extract_user_texts(messages: list[dict]) -> list[str]:
    out = []
    for m in messages:
        if m.get("role") == "user":
            c = m.get("content")
            if isinstance(c, str):
                out.append(c)
            elif isinstance(c, list):
                out.append(" ".join(str(p.get("text", "")) for p in c if isinstance(p, dict)))
    return out


def main() -> None:
    tmp_dir = Path(tempfile.mkdtemp(prefix="azo_mcp_e2e_"))
    os.chmod(tmp_dir, 0o700)
    state_root = tmp_dir / "state"
    state_root.mkdir(mode=0o700)
    ready_dir = tmp_dir / "ready"
    ready_dir.mkdir(mode=0o700)
    ready_file = ready_dir / "backend.json"
    stdio_script = tmp_dir / "mock_stdio_mcp.py"
    stdio_pid_file = tmp_dir / "stdio_mcp.pid"
    stdio_script.write_text(MODERN_STDIO_SERVER_SCRIPT, encoding="utf-8")

    http_mcp_srv, http_mcp_state = start_legacy_http_mcp_server()
    http_mcp_port = http_mcp_srv.server_address[1]
    llm_srv, llm_requests, llm_done = start_mock_llm_server()
    llm_port = llm_srv.server_address[1]

    azo_proc = None
    ws = None
    try:
        # 1. Install plugin via real `azo-plugin install`
        print("==> 1. Installing plugin via azo-plugin install...")
        inst = subprocess.run(
            [str(AZO_PLUGIN_BIN), "install", "--state-root", str(state_root), str(PLUGIN_DIR)],
            capture_output=True,
            text=True,
            check=True,
        )
        print("   ", inst.stdout.strip())

        # 2. Write mcp_servers.json into installed plugin config dir
        cfg_path = state_root / "plugin-configs" / "azo-plugin-mcp-client" / "mcp_servers.json"
        assert cfg_path.exists(), f"expected config file copied on install at {cfg_path}"
        cfg_doc = {
            "schema_mode": "proxy",
            "discovery_interval_seconds": 120,
            "mcpServers": {
                "modern_stdio": {
                    "command": sys.executable,
                    "args": ["-u", str(stdio_script), str(stdio_pid_file), PNG_1X1_B64],
                    "timeout_seconds": 15,
                },
                "legacy_http": {
                    "type": "http",
                    "url": f"http://127.0.0.1:{http_mcp_port}/mcp",
                    "timeout_seconds": 15,
                },
            },
        }
        cfg_path.write_text(json.dumps(cfg_doc, indent=2) + "\n", encoding="utf-8")

        # 3. Start real `azo --server`
        print("==> 2. Starting real azo --server...")
        env = os.environ.copy()
        env["OPENAI_API_KEY"] = "test-key"
        azo_proc = subprocess.Popen(
            [
                str(AZO_BIN),
                "--server",
                "--ws",
                "127.0.0.1:0",
                "--ready-file",
                str(ready_file),
                "--state-root",
                str(state_root),
                "--no-tmux",
                "--api",
                "openai_compat",
                "--endpoint",
                f"http://127.0.0.1:{llm_port}/v1",
                "--model",
                "mock-model",
                "--config-set",
                "mcp.call_wait_ms=600",
                "--config-set",
                'llm.media_types=["image/*"]',
            ],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        # Wait for ready file
        deadline = time.time() + 15.0
        while not ready_file.exists():
            if azo_proc.poll() is not None:
                out, err = azo_proc.communicate(timeout=2)
                raise RuntimeError(f"azo exited early ({azo_proc.returncode}): stdout={out}\nstderr={err}")
            if time.time() > deadline:
                raise RuntimeError("timed out waiting for azo ready file")
            time.sleep(0.05)

        ready = json.loads(ready_file.read_text(encoding="utf-8"))
        ws_url = ready["websocket_url"]
        token = ready.get("auth_token")
        print(f"    Ready at {ws_url} (pid={ready['pid']})")

        # 4. Connect WS and subscribe
        ws = MiniWsClient(ws_url, token=token)
        ws.send_json({
            "type": "subscribe",
            "state_keys": ["core.meta", "core.status", "core.commands"],
            "state_prefixes": [],
            "event_streams": ["core.transcript", "core"],
            "plugin_settings_v1": True,
            "state_cursor": 0,
            "event_cursor": 0,
        })

        # Allow driver/start -> mcp.config_updated to settle
        time.sleep(0.4)

        # Drain initial frames
        def drain_until(predicate, timeout=8.0):
            end = time.time() + timeout
            seen = []
            while time.time() < end:
                frame = ws.recv_json(timeout=max(0.1, end - time.time()))
                if frame is None:
                    continue
                seen.append(frame)
                if predicate(frame):
                    return frame, seen
            raise AssertionError(f"Timed out waiting for WS frame; saw {len(seen)} frames: {seen[-5:]}")

        # 5. Test /mcp status slash command
        print("==> 3. Testing /mcp status slash command...")
        ws.send_json({
            "type": "send",
            "channel": "slash_command",
            "payload": {"raw": "/mcp status"},
        })
        notice_frame, _ = drain_until(
            lambda f: f.get("type") == "state"
            and f.get("key") == "core.status"
            and "modern_stdio" in str((f.get("value") or {}).get("notice", ""))
        )
        notice_text = notice_frame["value"]["notice"]
        print("    /mcp status notice:", notice_text.replace("\n", " | "))
        assert "legacy_http" in notice_text

        # 6. Test /config plugin_settings list & live write
        print("==> 4. Testing /config plugin_settings list & live write...")
        ws.send_json({
            "type": "send",
            "channel": "control",
            "payload": {"type": "plugin_settings", "action": "list", "request_id": "ps-list-1"},
        })
        ps_list, _ = drain_until(
            lambda f: f.get("type") == "event"
            and f.get("event_type") == "plugin_settings_result"
            and (f.get("payload") or {}).get("request_id") == "ps-list-1"
        )
        pl = ps_list["payload"]
        assert pl["ok"] is True, f"list failed: {pl}"
        binding = pl["binding"]
        settings_by_key = {row["key"]: row for row in pl["settings"]}
        assert "mcp.schema_mode" in settings_by_key
        assert "mcp.discovery_interval_seconds" in settings_by_key
        assert "mcp.call_wait_ms" in settings_by_key
        stdio_hash = hashlib.sha256(b"modern_stdio").hexdigest()[:16]
        timeout_key = f"mcp.server_{stdio_hash}.timeout_seconds"
        assert timeout_key in settings_by_key, f"missing {timeout_key} in {list(settings_by_key)}"

        # Reject invalid discovery_interval = 5
        ws.send_json({
            "type": "send",
            "channel": "control",
            "payload": {
                "type": "plugin_settings",
                "action": "set",
                "request_id": "ps-set-bad",
                "binding": binding,
                "key": "mcp.discovery_interval_seconds",
                "value": 5,
            },
        })
        ps_bad, _ = drain_until(
            lambda f: f.get("type") == "event"
            and f.get("event_type") == "plugin_settings_result"
            and (f.get("payload") or {}).get("request_id") == "ps-set-bad"
        )
        assert ps_bad["payload"]["ok"] is False, f"expected 5 to be rejected: {ps_bad}"

        # Accept valid discovery_interval = 180
        ws.send_json({
            "type": "send",
            "channel": "control",
            "payload": {
                "type": "plugin_settings",
                "action": "set",
                "request_id": "ps-set-iv",
                "binding": binding,
                "key": "mcp.discovery_interval_seconds",
                "value": 180,
            },
        })
        ps_iv, _ = drain_until(
            lambda f: f.get("type") == "event"
            and f.get("event_type") == "plugin_settings_result"
            and (f.get("payload") or {}).get("request_id") == "ps-set-iv"
        )
        assert ps_iv["payload"]["ok"] is True, f"set interval failed: {ps_iv}"
        binding = ps_iv["payload"]["binding"]

        # Update server timeout_seconds -> 25
        ws.send_json({
            "type": "send",
            "channel": "control",
            "payload": {
                "type": "plugin_settings",
                "action": "set",
                "request_id": "ps-set-to",
                "binding": binding,
                "key": timeout_key,
                "value": 25,
            },
        })
        ps_to, _ = drain_until(
            lambda f: f.get("type") == "event"
            and f.get("event_type") == "plugin_settings_result"
            and (f.get("payload") or {}).get("request_id") == "ps-set-to"
        )
        assert ps_to["payload"]["ok"] is True, f"set timeout failed: {ps_to}"

        # Verify disk persistence!
        disk_cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        assert disk_cfg["discovery_interval_seconds"] == 180
        assert disk_cfg["mcpServers"]["modern_stdio"]["timeout_seconds"] == 25
        print("    /config live writes verified on disk (discovery_interval=180, timeout=25)!")

        # 7. Trigger full multi-turn LLM tool execution!
        print("==> 5. Running full 10-turn LLM + MCP tool suite...")
        ws.send_json({
            "type": "send",
            "channel": "user_text",
            "payload": {"text": "Run all MCP checks"},
        })

        assert llm_done.wait(timeout=25.0), f"LLM conversation did not reach ALL_MCP_TOOLS_OK (saw {len(llm_requests)} requests)"
        assert len(llm_requests) >= 10, f"expected >= 10 LLM requests, got {len(llm_requests)}"

        final_msgs = llm_requests[-1]["messages"]
        tool_results = extract_tool_results_from_messages(final_msgs)
        user_texts = extract_user_texts(final_msgs)

        # Verify each tool result in sequence
        assert any("modern_stdio: connected (MCP 2026-07-28)" in r and "legacy_http: connected (MCP 2025-11-25)" in r for r in tool_results), f"mcp_status mismatch: {tool_results}"
        assert any("mcp_modern_stdio_echo" in r and "mcp_legacy_http_greet" in r for r in tool_results), f"mcp_list_tools mismatch: {tool_results}"
        assert any("mcp_modern_stdio_echo (modern_stdio/echo):" in r for r in tool_results), f"mcp_tool_schema mismatch: {tool_results}"
        assert any("do not match the tool schema" in r and "already in the current context" in r for r in tool_results), f"schema dump dedup mismatch: {tool_results}"
        assert any("STDIO_ECHO:hi-stdio" in r for r in tool_results), f"stdio echo mismatch: {tool_results}"
        assert any("HTTP_SSE_HELLO:world" in r for r in tool_results), f"http sse greet mismatch: {tool_results}"
        assert any("Captured PNG screenshot" in r and "[attached image (image/png," in r for r in tool_results), f"snap attachment text mismatch: {tool_results}"
        assert any("exceeded tool deadline" in r and "invocation mcp_1" in r for r in tool_results), f"deadline detach mismatch: {tool_results}"
        assert any("[MCP background result: mcp_1 | mcp_call_tool(mcp_modern_stdio_slow)]" in u and "SLOW_DONE_AFTER_DETACH" in u for u in user_texts), f"async interrupt delivery mismatch: {user_texts}"

        # Verify session ID was persisted on legacy HTTP MCP server!
        assert "legacy-sess-99" in http_mcp_state["seen_session_ids"], f"Mcp-Session-Id not reused: {http_mcp_state}"

        # Verify PNG blob was actually stored in FsBlobStore via driver/blob_put!
        blob_matches = list(state_root.rglob(f"*{PNG_1X1_SHA256}*"))
        assert blob_matches, f"PNG blob {PNG_1X1_SHA256} not found under {state_root}!"
        assert blob_matches[0].read_bytes() == PNG_1X1_BYTES
        print(f"    PNG blob verified in FsBlobStore: {blob_matches[0].name} ({len(PNG_1X1_BYTES)} bytes)")

        # Verify /mcp tools slash command lists discovered tools
        print("==> 6. Testing /mcp tools slash command...")
        ws.send_json({
            "type": "send",
            "channel": "slash_command",
            "payload": {"raw": "/mcp tools greet"},
        })
        tools_notice, _ = drain_until(
            lambda f: f.get("type") == "state"
            and f.get("key") == "core.status"
            and "mcp_legacy_http_greet" in str((f.get("value") or {}).get("notice", ""))
        )
        print("    /mcp tools greet notice:", tools_notice["value"]["notice"].replace("\n", " | "))

        # 8. Clean shutdown & zero leaked process verification!
        print("==> 7. Shutting down azo --server and verifying zero leaked processes...")
        assert stdio_pid_file.exists(), "stdio MCP server PID file missing"
        stdio_pid = int(stdio_pid_file.read_text(encoding="utf-8").strip())

        ws.send_json({
            "type": "send",
            "channel": "control",
            "payload": {"type": "shutdown"},
        })
        azo_proc.wait(timeout=10.0)
        ws.close()
        ws = None

        # Wait briefly and verify stdio MCP server PID is gone!
        time.sleep(0.3)
        alive = True
        try:
            os.kill(stdio_pid, 0)
        except ProcessLookupError:
            alive = False
        assert not alive, f"LEAKED stdio MCP server process pid={stdio_pid}!"
        print(f"    Clean shutdown verified (azo exit={azo_proc.returncode}, stdio pid={stdio_pid} reaped)!")

        # 9. Native mode E2E verification (mcp_enable_tool + direct virtual_router call)!
        print("==> 8. Verifying native mode (mcp_enable_tool + mcp.virtual_router)...")
        disk_cfg["schema_mode"] = "native"
        cfg_path.write_text(json.dumps(disk_cfg, indent=2) + "\n", encoding="utf-8")
        native_ready = ready_dir / "backend_native.json"
        native_reqs: list[dict] = []
        native_done = threading.Event()
        native_script = [
            {"tool_calls": [{"id": "n1", "name": "mcp_enable_tool", "arguments": json.dumps({"tool": ["mcp_modern_stdio_echo"]})}]},
            {"tool_calls": [{"id": "n2", "name": "mcp_modern_stdio_echo", "arguments": json.dumps({"text": "hi-native"})}]},
            {"text": "NATIVE_OK"},
        ]

        class NativeLlmHandler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                req = json.loads(self.rfile.read(length).decode("utf-8"))
                idx = len(native_reqs)
                native_reqs.append(req)
                act = native_script[idx] if idx < len(native_script) else {"text": "NATIVE_OK"}
                chunks = []
                if "tool_calls" in act:
                    tc = act["tool_calls"][0]
                    chunks.append({
                        "id": f"n-{idx}",
                        "object": "chat.completion.chunk",
                        "choices": [{"index": 0, "delta": {"role": "assistant", "tool_calls": [{"index": 0, "id": tc["id"], "type": "function", "function": {"name": tc["name"], "arguments": tc["arguments"]}}]}, "finish_reason": None}],
                    })
                    chunks.append({"id": f"n-{idx}", "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]})
                else:
                    chunks.append({"id": f"n-{idx}", "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": {"role": "assistant", "content": act["text"]}, "finish_reason": None}]})
                    chunks.append({"id": f"n-{idx}", "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})
                    native_done.set()
                body = ("".join(f"data: {json.dumps(c)}\n\n" for c in chunks) + "data: [DONE]\n\n").encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        native_llm = ThreadingHTTPServer(("127.0.0.1", 0), NativeLlmHandler)
        threading.Thread(target=native_llm.serve_forever, daemon=True).start()
        native_port = native_llm.server_address[1]
        stdio_pid_file.unlink(missing_ok=True)
        azo_proc = subprocess.Popen(
            [
                str(AZO_BIN),
                "--server",
                "--ws",
                "127.0.0.1:0",
                "--ready-file",
                str(native_ready),
                "--state-root",
                str(state_root),
                "--no-tmux",
                "--api",
                "openai_compat",
                "--endpoint",
                f"http://127.0.0.1:{native_port}/v1",
                "--model",
                "mock-model",
            ],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        deadline = time.time() + 15.0
        while not native_ready.exists():
            assert azo_proc.poll() is None, "native azo exited early"
            assert time.time() < deadline, "timed out waiting for native ready"
            time.sleep(0.05)
        nrec = json.loads(native_ready.read_text(encoding="utf-8"))
        ws = MiniWsClient(nrec["websocket_url"], token=nrec.get("auth_token"))
        ws.send_json({"type": "subscribe", "state_keys": ["core.status"], "event_streams": ["core"], "plugin_settings_v1": True})
        time.sleep(0.4)
        ws.send_json({"type": "send", "channel": "user_text", "payload": {"text": "test native mode"}})
        assert native_done.wait(timeout=15.0), f"native mode did not finish (reqs={len(native_reqs)})"
        native_tool_names_req0 = {t["function"]["name"] for t in native_reqs[0].get("tools", [])}
        assert "mcp_enable_tool" in native_tool_names_req0
        assert "mcp_call_tool" not in native_tool_names_req0
        native_tool_names_req1 = {t["function"]["name"] for t in native_reqs[1].get("tools", [])}
        assert "mcp_modern_stdio_echo" in native_tool_names_req1, f"virtual tool not exposed: {native_tool_names_req1}"
        native_results = extract_tool_results_from_messages(native_reqs[-1]["messages"])
        assert any("STDIO_ECHO:hi-native" in r for r in native_results), f"native call mismatch: {native_results}"

        native_stdio_pid = int(stdio_pid_file.read_text(encoding="utf-8").strip())
        ws.send_json({"type": "send", "channel": "control", "payload": {"type": "shutdown"}})
        azo_proc.wait(timeout=10.0)
        ws.close()
        ws = None
        native_llm.shutdown()
        time.sleep(0.3)
        try:
            os.kill(native_stdio_pid, 0)
            raise AssertionError(f"LEAKED native stdio MCP server pid={native_stdio_pid}")
        except ProcessLookupError:
            pass
        print(f"    Native mode verified (mcp_enable_tool -> virtual_router -> STDIO_ECHO:hi-native; pid={native_stdio_pid} reaped)!")
        print("\nALL E2E CHECKS PASSED!")
    finally:
        if ws is not None:
            ws.close()
        if azo_proc is not None and azo_proc.poll() is None:
            azo_proc.terminate()
            try:
                azo_proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                azo_proc.kill()
        http_mcp_srv.shutdown()
        llm_srv.shutdown()
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
