"""Proxy-mode (frozen tool surface) tests for the MCP client plugin."""
from __future__ import annotations

import base64
import json
import random
import struct
import tempfile
import unittest
import zlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from agent_utils.core.events import (
    InputReceived,
    IoCompleted,
    IoFailed,
    IoInterrupted,
    ReadinessReady,
    SessionRestored,
    TurnSettled,
)
from agent_utils.core.state import Entry
from agent_utils.features.interrupts import interrupts_feature
from agent_utils.runtime.loop import Runtime
from agent_utils.runtime.simulation import SimOutcome, SimulationRuntime
from agent_utils.storage.serialization import capture_session_document, restore_session_document

from test_mcp_gating import build_mcp_session, mcp, run_tool_call, tool

PROXY_SURFACE = {"mcp_status", "mcp_list_tools", "mcp_tool_schema", "mcp_call_tool"}


def strict_tool(name: str = "scan", *, extra_required: tuple[str, ...] = ()) -> dict:
    props = {
        "target": {"type": "string", "description": "SCHEMA_SENTINEL_TARGET"},
        "mode": {"type": "string", "enum": ["fast", "slow"], "description": "SCHEMA_SENTINEL_MODE"},
    }
    for req in extra_required:
        props[req] = {"type": "string", "description": f"SCHEMA_SENTINEL_{req.upper()}"}
    return {
        "name": name,
        "description": "Strict scan tool",
        "inputSchema": {
            "type": "object",
            "properties": props,
            "required": ["target", *extra_required],
            "additionalProperties": False,
        },
    }


def make_proxy_fixture():
    registry = mcp.MCPClientRegistry()
    registry._load_config = Mock()
    registry._servers = {
        name: mcp.MCPServerConfig(name=name, command="unused")
        for name in ("rea", "other_srv", "strict")
    }
    registry._clients = {name: Mock(tools_dirty=False) for name in registry._servers}
    for client in registry._clients.values():
        client.is_running.return_value = True
        client.protocol_version = "2026-07-28"
    registry._schedule_discovery = Mock()
    registry._wait_for_discovery = Mock()
    registry._install_virtual_tools("rea", [tool("inspect"), tool("analyze", "Analyze assembly")])
    registry._install_virtual_tools("other_srv", [tool("inspect")])
    registry._install_virtual_tools("strict", [strict_tool()])
    session, catalog, driver = build_mcp_session(registry, schema_mode="proxy")
    return registry, session, catalog, driver


class ProxySurfaceTests(unittest.TestCase):
    def setUp(self):
        self.registry, self.session, self.catalog, self.driver = make_proxy_fixture()
        self.addCleanup(self.registry.close_all)

    def _call(self, name: str, **args):
        return run_tool_call(self.session, self.driver, name, **args)

    def _dumps(self) -> dict[str, dict]:
        return self.session.state.durable("mcp_client", mcp.MCPClientState).schema_dumps

    def _install_handoff(self, *, source_end: int, tail_start: int, error: str | None = None) -> None:
        doc = SimpleNamespace(
            error=error,
            source_end_turn=0,
            source_end_entry_index=source_end,
            preserved_tail_start_entry_index=tail_start,
        )
        self.session.state.context_compaction = SimpleNamespace(handoff_docs=[doc])

    def test_frozen_surface_and_no_enabled_leaks(self):
        self.session.render()
        self.assertEqual(set(self.session.state.tool_schemas), PROXY_SURFACE)
        self.assertNotIn("SCHEMA_SENTINEL", json.dumps(list(self.session.state.tool_schemas.values())))
        # Proxy mcp_status omits enabled counts and description avoids 'enabled'.
        status_desc = self.session.state.tool_schemas["mcp_status"]["schema"]["function"]["description"]
        self.assertNotIn("enabled", status_desc)
        # Even if durable enabled_tools has leftover native selections, proxy mode hides them.
        self.session.state.durable("mcp_client", mcp.MCPClientState).enabled_tools = ["mcp_rea_inspect"]
        st = self._call("mcp_status")
        self.assertFalse(st.error, st.result)
        self.assertNotIn("enabled", st.result)
        found = self._call("mcp_list_tools", query="inspect")
        self.assertFalse(found.error, found.result)
        self.assertIn("mcp_rea_inspect", found.result)
        self.assertNotIn("[enabled]", found.result)
        self.assertEqual(set(self.session.state.tool_schemas), PROXY_SURFACE)

    def test_proxy_publisher_strips_owned_endpoints(self):
        self.session.state.tool_schemas["mcp_strict_scan"] = {
            "available": True,
            "schema": {"type": "function", "function": {"name": "mcp_strict_scan", "description": "old"}},
            "mcp_endpoint": True,
        }
        self.session.render()
        self.assertEqual(set(self.session.state.tool_schemas), PROXY_SURFACE)

    def test_invoke_resolution_normalization_and_routing(self):
        self.registry._clients["rea"].call_tool.return_value = {"content": [{"type": "text", "text": "ok"}]}
        self.registry._clients["other_srv"].call_tool.return_value = {"content": [{"type": "text", "text": "ok2"}]}

        res = self._call("mcp_call_tool", tool="mcp_rea_inspect", args={"path": "/x"})
        self.assertFalse(res.error, res.result)
        self.assertIn("MCP TOOL RESULT: rea/inspect", res.result)
        self.registry._clients["rea"].call_tool.assert_called_once_with("inspect", {"path": "/x"})

        # Server name with uppercase/punctuation is normalized via _clean_token.
        res2 = self._call("mcp_call_tool", tool="inspect", server="Other Srv!", args={"path": "/y"})
        self.assertFalse(res2.error, res2.result)
        self.assertIn("MCP TOOL RESULT: other_srv/inspect", res2.result)

        # Ambiguous, wrong server, unknown, bad shapes.
        amb = self._call("mcp_call_tool", tool="inspect")
        self.assertTrue(amb.error)
        self.assertIn("ambiguous", amb.result)
        wrong = self._call("mcp_call_tool", tool="mcp_rea_inspect", server="Other Srv!")
        self.assertTrue(wrong.error)
        self.assertIn("belongs to server 'rea'", wrong.result)
        unk = self._call("mcp_call_tool", tool="mcp_nope")
        self.assertTrue(unk.error)
        self.assertIn("mcp_list_tools", unk.result)
        ctrl = self._call("mcp_call_tool", tool="mcp_list_tools")
        self.assertTrue(ctrl.error)
        self.assertIn("direct top-level tool", ctrl.result)
        self.assertTrue(self._call("mcp_call_tool", tool="").error)
        self.assertTrue(self._call("mcp_call_tool", tool="mcp_rea_inspect", args=["bad"]).error)

    def test_invoke_validation_dedup_compaction_forget_and_drift(self):
        # First invalid call diagnoses and dumps schema.
        r1 = self._call("mcp_call_tool", tool="mcp_strict_scan", args={"mode": "fast"})
        self.assertTrue(r1.error)
        self.assertIn("target", r1.result)
        self.assertIn("SCHEMA_SENTINEL_TARGET", r1.result)
        idx1 = self._dumps()["mcp_strict_scan"]["entry"]

        # Second invalid call in same visible context suppresses schema.
        r2 = self._call("mcp_call_tool", tool="mcp_strict_scan", args={"mode": "fast"})
        self.assertTrue(r2.error)
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", r2.result)
        self.assertIn("already in the current context", r2.result)

        # Inactive/error handoff does not re-dump.
        self._install_handoff(source_end=idx1, tail_start=idx1 + 1, error="failed")
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", self._call("mcp_call_tool", tool="mcp_strict_scan", args={}).result)
        self._install_handoff(source_end=idx1, tail_start=idx1)  # source_end >= tail_start -> inactive
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", self._call("mcp_call_tool", tool="mcp_strict_scan", args={}).result)

        # Active compaction handoff removing dump triggers re-dump.
        self._install_handoff(source_end=idx1, tail_start=idx1 + 1)
        r3 = self._call("mcp_call_tool", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r3.result)
        idx2 = self._dumps()["mcp_strict_scan"]["entry"]
        self.assertGreater(idx2, idx1)

        # Marking that entry forgotten triggers re-dump even without new compaction.
        self.session.state.entries[idx2].forgotten = True
        r4 = self._call("mcp_call_tool", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r4.result)

        # Background schema drift invalidates hash and re-dumps updated schema.
        self.registry._install_virtual_tools("strict", [strict_tool(extra_required=("fmt",))])
        self.catalog.update(self.registry.virtual_tools)
        r5 = self._call("mcp_call_tool", tool="mcp_strict_scan", args={"target": "/bin/ls"})
        self.assertTrue(r5.error)
        self.assertIn("SCHEMA_SENTINEL_FMT", r5.result)

    def test_schema_dump_visibility_handles_undo_sparse_index_and_reuse(self):
        r1 = self._call("mcp_call_tool", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r1.result)
        idx = self._dumps()["mcp_strict_scan"]["entry"]

        # /undo truncating entries below the recorded index invalidates visibility.
        self.session.state.entries = self.session.state.entries[:idx]
        r2 = self._call("mcp_call_tool", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r2.result)

        # Reused index occupied by an unrelated user entry does not suppress dump.
        self.session.state.entries = [Entry(messages=[{"role": "user", "content": "hi"}], index=idx, step=1)]
        self._dumps()["mcp_strict_scan"]["entry"] = idx
        r3 = self._call("mcp_call_tool", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r3.result)

        # Sparse / non-positional Entry.index is matched by Entry.index, not list pos.
        last_entry = self.session.state.entries[-1]
        last_entry.index = 99
        self._dumps()["mcp_strict_scan"]["entry"] = 99
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", self._call("mcp_call_tool", tool="mcp_strict_scan", args={}).result)
        last_entry.forgotten = True
        self.assertIn("SCHEMA_SENTINEL_TARGET", self._call("mcp_call_tool", tool="mcp_strict_scan", args={}).result)

    def test_large_schema_dump_is_truncated_in_invoke_diagnose(self):
        huge = {
            "name": "huge",
            "description": "Huge schema tool",
            "inputSchema": {
                "type": "object",
                "properties": {f"field_{i}": {"type": "string", "description": "x" * 200} for i in range(150)},
                "required": ["field_0"],
            },
        }
        self.registry._install_virtual_tools("strict", [huge])
        self.catalog.update(self.registry.virtual_tools)
        res = self._call("mcp_call_tool", tool="mcp_strict_huge", args={})
        self.assertTrue(res.error)
        self.assertIn("truncated; call mcp_tool_schema for the full schema", res.result)

    def test_invoke_mcp_end_to_end_through_runtime(self):
        self.registry._clients["rea"].call_tool.return_value = {"content": [{"type": "text", "text": "rt-ok"}]}
        with Runtime(self.session, drivers=[self.driver]) as rt:
            self.assertTrue(rt.step_once(timeout=1.0))  # initial MCPCatalogUpdated from driver.start()
            rt.post(InputReceived(message={
                "role": "assistant",
                "content": "",
                "tool_calls": [{
                    "id": "tc_inv",
                    "type": "function",
                    "function": {"name": "mcp_call_tool", "arguments": json.dumps({"tool": "mcp_rea_inspect", "args": {"path": "/z"}})},
                }],
            }))
            self.assertTrue(rt.step_once(timeout=1.0))
            self.assertTrue(rt.step_once(timeout=2.0))
            tc = self.session.state.last_tool_calls[-1]
            self.assertFalse(tc.error, tc.result)
            self.assertIn("rt-ok", tc.result)

    def test_mcp_schema_strips_dedups_and_shares_budget(self):
        res = self._call("mcp_tool_schema", tools=[" mcp_strict_scan ", "mcp_strict_scan", "mcp_nope"])
        self.assertFalse(res.error, res.result)
        self.assertEqual(res.result.count("strict/scan"), 1)
        self.assertIn("Unknown MCP tool(s): mcp_nope", res.result)
        self.assertEqual(set(self._dumps()), {"mcp_strict_scan"})
        # mcp_call_tool now suppresses schema dump.
        inv = self._call("mcp_call_tool", tool="mcp_strict_scan", args={})
        self.assertTrue(inv.error)
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", inv.result)
        # All-unknown or bad shape -> error.
        self.assertTrue(self._call("mcp_tool_schema", tools=["mcp_nope"]).error)
        self.assertTrue(self._call("mcp_tool_schema", tools=[]).error)
        self.assertTrue(self._call("mcp_tool_schema", tools="mcp_strict_scan").error)

    def test_validate_tool_args_spec_and_hostile_schemas(self):
        # Open schema allows extras; closed schema rejects extras unless matched by patternProperties.
        open_s = {"type": "object", "properties": {"p": {"type": "string"}}}
        self.assertEqual(mcp._validate_tool_args(open_s, {"p": "a", "extra": 1}), [])
        closed_s = {**open_s, "additionalProperties": False}
        self.assertTrue(mcp._validate_tool_args(closed_s, {"p": "a", "extra": 1}))
        pat_s = {**closed_s, "patternProperties": {"^x_": {"type": "integer"}}}
        self.assertEqual(mcp._validate_tool_args(pat_s, {"p": "a", "x_id": 7}), [])
        # bool is not integer; enum rejects bool for int.
        self.assertTrue(mcp._validate_tool_args({"properties": {"n": {"type": "integer"}}}, {"n": True}))
        self.assertTrue(mcp._validate_tool_args({"properties": {"n": {"enum": [1, 2]}}}, {"n": True}))
        # Fallback path agrees on patternProperties and bool/int enum.
        self.assertEqual(mcp._fallback_validate_args(pat_s, {"p": "a", "x_id": 7}), [])
        self.assertTrue(mcp._fallback_validate_args({"properties": {"n": {"enum": [1, 2]}}}, {"n": True}))
        # Cyclic, malformed (required as string), and Draft-04 schemas fail open instead of blocking.
        cyclic: dict = {"type": "object"}
        cyclic["self"] = cyclic
        self.assertEqual(mcp._validate_tool_args(cyclic, {"a": 1}), [])
        self.assertEqual(mcp._validate_tool_args({"properties": "bad", "additionalProperties": False}, {"a": 1}), [])
        self.assertEqual(mcp._validate_tool_args({"type": "object", "required": "path"}, {"path": "/x"}), [])
        draft4 = {"type": "object", "properties": {"n": {"type": "number", "minimum": 0, "exclusiveMinimum": True}}}
        self.assertEqual(mcp._validate_tool_args(draft4, {"n": 1}), [])
        # >8 issues truncated with trailer.
        many = {"properties": {f"k{i}": {"type": "string"} for i in range(12)}, "required": [f"k{i}" for i in range(12)]}
        issues = mcp._validate_tool_args(many, {})
        self.assertEqual(len(issues), 9)
        self.assertIn("4 more issue(s)", issues[-1])

    def test_invoke_error_and_catalog_merge(self):
        self.driver.execute = Mock(
            return_value=mcp.MCPCallResult(text="backend failed", is_error=True, catalog=self.registry.virtual_tools)
        )
        res = self._call("mcp_call_tool", tool="mcp_rea_inspect", args={"path": "/x"})
        self.assertTrue(res.error)
        self.assertIn("backend failed", res.result)


class ProxyDurabilityAndDstTests(unittest.TestCase):
    def setUp(self):
        self.registry, self.session, self.catalog, self.driver = make_proxy_fixture()
        self.addCleanup(self.registry.close_all)

    def test_schema_dumps_roundtrip_and_v1_migration(self):
        run_tool_call(self.session, self.driver, "mcp_call_tool", tool="mcp_strict_scan", args={})
        dumps_before = dict(self.session.state.durable("mcp_client", mcp.MCPClientState).schema_dumps)
        doc = json.loads(json.dumps(capture_session_document(self.session.state, self.session.pipeline)))
        restored, _, _ = build_mcp_session(catalog=mcp.MCPCatalog(), schema_mode="proxy")
        restore_session_document(doc, restored.pipeline, state=restored.state)
        restored.step(SessionRestored())
        self.assertEqual(restored.state.durable(mcp.MCP_CLIENT_DURABLE_SPEC).schema_dumps, dumps_before)

        # v1 -> v2 migration
        v1_doc = {
            "format_version": 2,
            "meta": {"session_id": "v1", "component_types": {}},
            "core": {}, "components": {}, "attrs": {}, "entries": [],
            "features": {"mcp_client": {"__durable_v__": 1, "__data__": {"enabled_tools": ["mcp_rea_inspect"]}}},
        }
        migrated, _, _ = build_mcp_session(catalog=mcp.MCPCatalog(), schema_mode="proxy")
        restore_session_document(v1_doc, migrated.pipeline, state=migrated.state)
        st = migrated.state.durable(mcp.MCP_CLIENT_DURABLE_SPEC)
        self.assertEqual(st.enabled_tools, ["mcp_rea_inspect"])
        self.assertEqual(st.schema_dumps, {})

    def test_schema_mode_resolution_and_dst_hooks(self):
        missing = Path(tempfile.gettempdir()) / "azo_mcp_proxy_missing_cfg.json"
        with patch.object(mcp, "_default_config_path", lambda: missing):
            self.assertEqual(mcp._resolve_schema_mode(None), "proxy")
            self.assertEqual(mcp._resolve_schema_mode({"mcp": {"schema_mode": "native"}}), "native")
            self.assertEqual(mcp._resolve_schema_mode({"mcp": {"schema_mode": "bogus"}}), "proxy")
        with tempfile.TemporaryDirectory() as d:
            disk_cfg = Path(d) / "mcp_servers.json"
            disk_cfg.write_text(json.dumps({"schema_mode": "native", "mcpServers": {}}))
            with patch.object(mcp, "_default_config_path", lambda: disk_cfg):
                self.assertEqual(mcp._resolve_schema_mode({}), "native")
        with self.assertRaises(ValueError):
            mcp.mcp_client_feature(include_driver=False, schema_mode="bogus")

        rng = random.Random(7)
        self.assertIsInstance(mcp.fuzz_tool_args("mcp_call_tool", rng, self.session.state), dict)
        self.assertIsInstance(mcp.fuzz_tool_args("mcp_tool_schema", rng, self.session.state), dict)

        run_tool_call(self.session, self.driver, "mcp_call_tool", tool="mcp_strict_scan", args={})
        mcp.check_invariants(self.session)
        # Proxy mode invariant rejects leaked owned endpoints.
        self.session.state.tool_schemas["mcp_rea_inspect"] = {
            "available": True,
            "schema": {"type": "function", "function": {"name": "mcp_rea_inspect", "description": "[MCP:rea/inspect]"}},
            "mcp_endpoint": True,
        }
        with self.assertRaises(AssertionError):
            mcp.check_invariants(self.session)


def _tiny_png_bytes() -> bytes:
    """Build a valid 1x1 RGB PNG in pure stdlib."""
    def _chunk(ctype: bytes, payload: bytes) -> bytes:
        crc = zlib.crc32(ctype + payload) & 0xFFFFFFFF
        return struct.pack(">I", len(payload)) + ctype + payload + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0)
    raw = b"\x00\xff\x00\x00"  # filter=0, 1 red pixel
    return b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", zlib.compress(raw)) + _chunk(b"IEND", b"")


class MCPAttachmentTests(unittest.TestCase):
    def setUp(self):
        self.png = _tiny_png_bytes()
        self.png_b64 = base64.b64encode(self.png).decode("ascii")
        self.registry = mcp.MCPClientRegistry()
        self.registry._load_config = Mock()
        self.registry._servers = {"chrome": mcp.MCPServerConfig(name="chrome", command="unused")}
        self.registry._clients = {"chrome": Mock(tools_dirty=False)}
        self.registry._clients["chrome"].is_running.return_value = True
        self.registry._schedule_discovery = Mock()
        self.registry._wait_for_discovery = Mock()
        self.registry._install_virtual_tools("chrome", [tool("take_screenshot", "Capture viewport")])
        self.addCleanup(self.registry.close_all)

    def _vision_config(self) -> dict:
        return {
            "llm": {
                "default_model": "vision-local",
                "models": {
                    "vision-local": {
                        "harness": {
                            "api": "completions",
                            "capabilities": {"blob_media_types": ["image/png", "image/jpeg", "image/webp", "image/gif"]},
                        },
                        "openai": {"request": {"model": "vision-local"}},
                    }
                },
            }
        }

    def test_proxy_invoke_attaches_image_and_renders_to_provider_messages(self):
        from agent_zoo.features.attachments import attachments_feature
        from agent_zoo.llm.providers.common import _hoist_completions_tool_media

        cfg = self._vision_config()
        session, _, driver = build_mcp_session(
            self.registry,
            schema_mode="proxy",
            extra_features=[attachments_feature(cfg)],
        )
        session.state.active_model = "vision-local"
        self.registry._clients["chrome"].call_tool.return_value = {
            "content": [
                {"type": "text", "text": "Took a screenshot of the current viewport."},
                {"type": "image", "data": self.png_b64, "mimeType": "image/png"},
            ]
        }

        res = run_tool_call(session, driver, "mcp_call_tool", tool="mcp_chrome_take_screenshot", args={})
        self.assertFalse(res.error, res.result)
        self.assertIn("[attached image (image/png,", res.result)
        self.assertNotIn("chrome_take_screenshot", res.result.split("\n", 1)[1])
        self.assertNotIn("omitted", res.result)
        self.assertNotIn(self.png_b64, res.result)

        session.render()
        tool_msgs = [m for m in session.state.rendered_messages if m.get("role") == "tool"]
        self.assertEqual(len(tool_msgs), 1)
        self.assertIsInstance(tool_msgs[0]["content"], list)
        img_parts = [p for p in tool_msgs[0]["content"] if isinstance(p, dict) and p.get("type") == "image_url"]
        self.assertEqual(len(img_parts), 1)
        self.assertTrue(img_parts[0]["image_url"]["url"].startswith("data:image/png;base64,"))

        # Strict Chat Completions hoisting keeps role=tool text-only and appends a user carrier.
        hoisted = _hoist_completions_tool_media(session.state.rendered_messages)
        self.assertEqual(hoisted[-1]["role"], "user")
        self.assertTrue(any(p.get("type") == "image_url" for p in hoisted[-1]["content"]))

    def test_native_router_attaches_embedded_binary_resource(self):
        from agent_zoo.features.attachments import attachments_feature

        cfg = self._vision_config()
        session, _, driver = build_mcp_session(
            self.registry,
            schema_mode="native",
            extra_features=[attachments_feature(cfg)],
        )
        session.state.active_model = "vision-local"
        run_tool_call(session, driver, "mcp_enable_tool", tool=["mcp_chrome_take_screenshot"])
        self.registry._clients["chrome"].call_tool.return_value = {
            "content": [
                {
                    "type": "resource",
                    "resource": {
                        "uri": "file:///tmp/viewport.png",
                        "mimeType": "image/png",
                        "blob": f"data:image/png;base64,{self.png_b64}",
                    },
                }
            ]
        }
        res = run_tool_call(session, driver, "mcp_chrome_take_screenshot")
        self.assertFalse(res.error, res.result)
        self.assertIn("attached resource: viewport.png (image/png", res.result)
        self.assertNotIn(self.png_b64, res.result)
        session.render()
        tool_msgs = [m for m in session.state.rendered_messages if m.get("role") == "tool"]
        self.assertTrue(
            any(
                isinstance(m.get("content"), list)
                and any(isinstance(p, dict) and p.get("type") == "image_url" for p in m["content"])
                for m in tool_msgs
            )
        )

    def test_audio_and_video_mime_types_are_stored_in_attachment_store(self):
        from agent_zoo.features.attachments import attachments_feature

        session, _, driver = build_mcp_session(
            self.registry,
            schema_mode="proxy",
            extra_features=[attachments_feature(self._vision_config())],
        )
        wav_bytes = b"RIFF\x24\x00\x00\x00WAVEfmt "
        mp4_bytes = b"\x00\x00\x00\x18ftypmp42"
        wav_b64 = base64.b64encode(wav_bytes).decode("ascii")
        mp4_b64 = base64.b64encode(mp4_bytes).decode("ascii")
        self.registry._clients["chrome"].call_tool.return_value = {
            "content": [
                {"type": "audio", "data": wav_b64, "mimeType": "audio/wav"},
                {"type": "resource", "resource": {"uri": "file:///clip.mp4", "mimeType": "video/mp4", "blob": mp4_b64}},
            ]
        }
        res = run_tool_call(session, driver, "mcp_call_tool", tool="mcp_chrome_take_screenshot", args={})
        self.assertFalse(res.error, res.result)
        self.assertIn("[attached audio (audio/wav,", res.result)
        self.assertIn("attached resource: clip.mp4 (video/mp4", res.result)
        self.assertNotIn(wav_b64, res.result)
        self.assertNotIn(mp4_b64, res.result)
        store = session.state.attachment_store
        linked = store.linked_attachments()
        self.assertEqual([a["media_type"] for a in linked], ["audio/wav", "video/mp4"])
        self.assertEqual(store.get_blob(linked[0]["ref"]).data, wav_bytes)
        self.assertEqual(store.get_blob(linked[1]["ref"]).data, mp4_bytes)

    def test_invalid_or_unsupported_binary_blocks_degrade_safely_without_dumping_b64(self):
        mapping = self.registry.virtual_tools["mcp_chrome_take_screenshot"]
        fake_b64 = base64.b64encode(b"not-a-valid-png-payload").decode("ascii")
        text, atts = mcp._extract_call_result(mapping, {
            "content": [
                {"type": "image", "data": "!!!not-base64!!!", "mimeType": "image/png"},
                {"type": "image", "data": fake_b64, "mimeType": "image/png"},
                {"type": "resource", "resource": {"uri": "file:///a.bin", "mimeType": "application/octet-stream", "blob": fake_b64}},
            ]
        })
        self.assertEqual(atts, ())
        self.assertIn("invalid base64", text)
        self.assertIn("not a valid image/png", text)
        self.assertIn("unsupported or missing media type", text)
        self.assertNotIn(fake_b64, text)

    def test_anonymous_attachments_omit_fake_filenames_while_uri_resources_keep_basename(self):
        mapping = self.registry.virtual_tools["mcp_chrome_take_screenshot"]
        wav_b64 = base64.b64encode(b"RIFF\x24\x00\x00\x00WAVEfmt ").decode("ascii")
        text, atts = mcp._extract_call_result(mapping, {
            "content": [
                {"type": "text", "text": "Captured media."},
                {"type": "image", "data": self.png_b64, "mimeType": "image/png"},
                {"type": "audio", "data": wav_b64, "mimeType": "audio/wav"},
                {"type": "resource", "resource": {"uri": "file:///tmp/report.png", "mimeType": "image/png", "blob": self.png_b64}},
            ]
        })
        self.assertEqual([a.filename for a in atts], [None, None, "report.png"])
        self.assertIn("[attached image (image/png,", text)
        self.assertIn("[attached audio (audio/wav,", text)
        self.assertIn("[attached resource: report.png (image/png,", text)
        self.assertNotIn("chrome_take_screenshot.png", text)
        self.assertNotIn("chrome_take_screenshot_1", text)

    def test_line_wrapped_base64_and_uri_fragment_dot_sanitization(self):
        mapping = self.registry.virtual_tools["mcp_chrome_take_screenshot"]
        wrapped = "\n".join(self.png_b64[i : i + 20] for i in range(0, len(self.png_b64), 20))
        text, atts = mcp._extract_call_result(mapping, {
            "content": [
                {"type": "image", "data": wrapped, "mimeType": "image/png"},
                {"type": "resource", "resource": {"uri": "file:///tmp/pic.png?v=1#top", "mimeType": "image/png", "blob": wrapped}},
                {"type": "resource", "resource": {"uri": "file:///tmp/..", "mimeType": "image/png", "blob": wrapped}},
            ]
        })
        self.assertEqual(len(atts), 3)
        self.assertEqual([a.filename for a in atts], [None, "pic.png", None])
        self.assertIn("[attached resource: pic.png (image/png,", text)
        self.assertNotIn("pic.png#top", text)


class MCPLazyInitAndDeadlineDetachTests(unittest.TestCase):
    def setUp(self):
        self.png = _tiny_png_bytes()
        self.png_b64 = base64.b64encode(self.png).decode("ascii")
        self.scan_vtool = mcp.MCPVirtualTool(
            virtual_name="mcp_strict_scan",
            server_name="strict",
            tool_name="scan",
            schema={
                "type": "function",
                "function": {
                    "name": "mcp_strict_scan",
                    "description": "[MCP:strict/scan] Strict scan tool",
                    "parameters": strict_tool()["inputSchema"],
                },
            },
            description="Strict scan tool",
        )
        self.shot_vtool = mcp.MCPVirtualTool(
            virtual_name="mcp_chrome_take_screenshot",
            server_name="chrome",
            tool_name="take_screenshot",
            schema={
                "type": "function",
                "function": {
                    "name": "mcp_chrome_take_screenshot",
                    "description": "[MCP:chrome/take_screenshot] Capture viewport",
                    "parameters": {"type": "object", "properties": {}},
                },
            },
            description="Capture viewport",
        )
        self.discovered_catalog = {
            "mcp_strict_scan": self.scan_vtool,
            "mcp_chrome_take_screenshot": self.shot_vtool,
        }

    def _vision_config(self) -> dict:
        return {
            "llm": {
                "default_model": "vision-local",
                "models": {
                    "vision-local": {
                        "harness": {
                            "api": "completions",
                            "capabilities": {"blob_media_types": ["image/png", "image/jpeg"]},
                        },
                        "openai": {"request": {"model": "vision-local"}},
                    }
                },
            }
        }

    def _make_sim_session(
        self,
        *,
        schema_mode: str = "proxy",
        batch_deadline_s: float | None = 1.5,
        with_attachments: bool = False,
        catalog_tools: dict | None = None,
    ):
        from agent_zoo.features.attachments import attachments_feature

        extras = [interrupts_feature()]
        if with_attachments:
            extras.append(attachments_feature(self._vision_config()))
        session, catalog, _ = build_mcp_session(
            catalog=mcp.MCPCatalog(catalog_tools),
            extra_features=extras,
            batch_deadline_s=batch_deadline_s,
            schema_mode=schema_mode,
        )
        if with_attachments:
            session.state.active_model = "vision-local"
        return session, catalog

    @staticmethod
    def _assistant_call(name: str, args: dict, call_id: str = "tc_1") -> InputReceived:
        return InputReceived(message={
            "role": "assistant",
            "content": "",
            "tool_calls": [{
                "id": call_id,
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(args)},
            }],
        })

    def _sim_handler(
        self,
        *,
        init_delay: float = 0.05,
        exec_delay: float = 0.05,
        call_attachments: tuple = (),
        seen: list | None = None,
    ):
        def handler(_op_id, req, _sim):
            if seen is not None:
                seen.append(type(req).__name__)
            if isinstance(req, mcp.MCPInitRequest):
                return SimOutcome(value=mcp.MCPInitResult(catalog=self.discovered_catalog), delay=init_delay)
            if isinstance(req, mcp.MCPStatusRequest):
                return SimOutcome(
                    value=mcp.MCPStatusResult(
                        text="chrome: connected (MCP 2026-07-28); 1 tool\nstrict: connected (MCP 2026-07-28); 1 tool",
                        catalog=self.discovered_catalog,
                    ),
                    delay=init_delay,
                )
            if isinstance(req, mcp.MCPSearchRequest):
                return SimOutcome(
                    value=mcp.MCPSearchResult(
                        result={
                            "matches": [{
                                "name": "mcp_chrome_take_screenshot",
                                "server": "chrome",
                                "tool": "take_screenshot",
                                "description": "Capture viewport",
                            }],
                            "total": 1,
                            "next_offset": None,
                            "discovery": {"chrome": "ok: 1 tool(s)"},
                            "config_error": None,
                        },
                        catalog=self.discovered_catalog,
                    ),
                    delay=init_delay,
                )
            if isinstance(req, mcp.MCPCallToolRequest):
                return SimOutcome(
                    value=mcp.MCPCallResult(
                        text=f"MCP TOOL RESULT: {req.virtual_name}\nargs={json.dumps(req.arguments, sort_keys=True)}",
                        catalog=self.discovered_catalog,
                        attachments=call_attachments,
                    ),
                    delay=exec_delay,
                )
            raise AssertionError(f"Unexpected request: {req!r}")

        return handler

    def test_cold_start_all_bundled_tools_complete_synchronously_within_deadline(self):
        cases = [
            ("proxy", "mcp_status", {}, "chrome: connected"),
            ("proxy", "mcp_list_tools", {"query": "screenshot"}, "mcp_chrome_take_screenshot"),
            ("proxy", "mcp_tool_schema", {"tools": ["mcp_strict_scan"]}, "SCHEMA_SENTINEL_TARGET"),
            ("proxy", "mcp_call_tool", {"tool": "mcp_chrome_take_screenshot", "args": {}}, "MCP TOOL RESULT:"),
            ("native", "mcp_enable_tool", {"tool": ["mcp_chrome_take_screenshot"]}, '"enabled_count": 1'),
        ]
        for mode, tool_name, args, expected in cases:
            with self.subTest(mode=mode, tool=tool_name):
                seen: list[str] = []
                session, _ = self._make_sim_session(schema_mode=mode, batch_deadline_s=1.5)
                sim = SimulationRuntime(session)
                sim.register_handler(mcp.MCPRequest, self._sim_handler(init_delay=0.1, exec_delay=0.1, seen=seen))
                sim.inject(self._assistant_call(tool_name, args))
                sim.run_until_idle()
                tc = session.state.last_tool_calls[-1]
                self.assertFalse(tc.error, tc.result)
                self.assertIn(expected, tc.result)
                self.assertEqual(session.state.pending_interrupts, [])
                self.assertFalse(any(e.system_generated for e in session.state.entries))
                self.assertTrue(seen)

    def test_slow_init_detaches_and_auto_notifies_for_all_bundled_tools(self):
        cases = [
            ("proxy", "mcp_status", {}, "chrome: connected"),
            ("proxy", "mcp_list_tools", {"query": "screenshot"}, "mcp_chrome_take_screenshot"),
            ("proxy", "mcp_tool_schema", {"tools": ["mcp_strict_scan"]}, "SCHEMA_SENTINEL_TARGET"),
            ("proxy", "mcp_call_tool", {"tool": "mcp_strict_scan", "args": {"target": "/bin/ls"}}, "MCP TOOL RESULT: mcp_strict_scan"),
            ("native", "mcp_enable_tool", {"tool": ["mcp_chrome_take_screenshot"]}, '"enabled_count": 1'),
        ]
        for mode, tool_name, args, expected in cases:
            with self.subTest(mode=mode, tool=tool_name):
                session, _ = self._make_sim_session(schema_mode=mode, batch_deadline_s=0.5)
                sim = SimulationRuntime(session)
                sim.register_handler(mcp.MCPRequest, self._sim_handler(init_delay=1.2, exec_delay=0.2))
                sim.inject(self._assistant_call(tool_name, args))
                sim.run_until_idle()

                tc = session.state.last_tool_calls[-1]
                self.assertFalse(tc.error, tc.result)
                self.assertIn("initializing", tc.result.lower())
                self.assertIn("invocation mcp_1", tc.result)
                self.assertIn("interrupt", tc.result.lower())

                interrupt_entries = [e for e in session.state.entries if e.system_generated and e.role == "user"]
                self.assertEqual(len(interrupt_entries), 1, session.state.entries)
                text = interrupt_entries[0].messages[0]["content"]
                self.assertIn("[MCP background result: mcp_1 |", text)
                self.assertIn(expected, text)
                if mode == "native" and tool_name == "mcp_enable_tool":
                    self.assertIn("mcp_chrome_take_screenshot", session.state.tool_schemas)

    def test_slow_init_invoke_mcp_validation_error_interrupts_without_dispatching_call(self):
        seen: list[str] = []
        session, _ = self._make_sim_session(schema_mode="proxy", batch_deadline_s=0.5)
        sim = SimulationRuntime(session)
        sim.register_handler(mcp.MCPRequest, self._sim_handler(init_delay=1.2, exec_delay=0.1, seen=seen))
        sim.inject(self._assistant_call("mcp_call_tool", {"tool": "mcp_strict_scan", "args": {"mode": "fast"}}))
        sim.run_until_idle()

        self.assertEqual(seen, ["MCPInitRequest"])
        interrupt_entries = [e for e in session.state.entries if e.system_generated and e.role == "user"]
        self.assertEqual(len(interrupt_entries), 1)
        text = interrupt_entries[0].messages[0]["content"]
        self.assertIn("do not match the tool schema", text)
        self.assertIn("SCHEMA_SENTINEL_TARGET", text)

    def test_slow_exec_detaches_and_attaches_media_to_interrupt_entry_proxy_and_native(self):
        png_att = mcp.MCPAttachment(media_type="image/png", data=self.png, filename="chrome_take_screenshot.png")
        for mode, tool_name, args in (
            ("proxy", "mcp_call_tool", {"tool": "mcp_chrome_take_screenshot", "args": {}}),
            ("native", "mcp_chrome_take_screenshot", {}),
        ):
            with self.subTest(mode=mode):
                session, _ = self._make_sim_session(
                    schema_mode=mode,
                    batch_deadline_s=0.5,
                    with_attachments=True,
                    catalog_tools=self.discovered_catalog,
                )
                if mode == "native":
                    session.state.durable(mcp.MCP_CLIENT_DURABLE_SPEC).enabled_tools = ["mcp_chrome_take_screenshot"]
                    session.render()
                mcp._mcp_runtime(session.state, mcp.MCPCatalog()).initialized = True
                sim = SimulationRuntime(session)
                sim.register_handler(
                    mcp.MCPRequest,
                    self._sim_handler(init_delay=0.05, exec_delay=1.2, call_attachments=(png_att,)),
                )
                sim.inject(self._assistant_call(tool_name, args))
                sim.run_until_idle()

                tc = session.state.last_tool_calls[-1]
                self.assertFalse(tc.error, tc.result)
                self.assertIn("still running in the background", tc.result.lower())
                self.assertIn("invocation mcp_1", tc.result)
                self.assertIn("interrupt", tc.result.lower())

                interrupt_entries = [e for e in session.state.entries if e.system_generated and e.role == "user"]
                self.assertEqual(len(interrupt_entries), 1)
                self.assertIn("[MCP background result: mcp_1 |", interrupt_entries[0].messages[0]["content"])
                session.render()
                user_msgs = [m for m in session.state.rendered_messages if m.get("role") == "user"]
                self.assertEqual(len(user_msgs), 1)
                self.assertIsInstance(user_msgs[0]["content"], list)
                img_parts = [p for p in user_msgs[0]["content"] if isinstance(p, dict) and p.get("type") == "image_url"]
                self.assertEqual(len(img_parts), 1)
                self.assertTrue(img_parts[0]["image_url"]["url"].startswith("data:image/png;base64,"))

    def test_deferred_interrupt_attachments_bind_when_turn_settles(self):
        png_att = mcp.MCPAttachment(media_type="image/png", data=self.png, filename="chrome_take_screenshot.png")
        session, _ = self._make_sim_session(
            schema_mode="proxy",
            batch_deadline_s=0.5,
            with_attachments=True,
            catalog_tools=self.discovered_catalog,
        )
        # Seed an assistant entry and mark active_llm so InterruptDelivery defers on InterruptQueued.
        session.state.entries.append(Entry(messages=[{"role": "assistant", "content": "working"}], index=0, step=1))
        session.state.active_llm = "op_llm"
        rt = mcp._mcp_runtime(session.state, mcp.MCPCatalog())
        rt.initialized = True
        op_bg = session.state.io.submit(
            mcp.MCPCallToolRequest(virtual_name="mcp_chrome_take_screenshot", arguments={}),
            tag="tool",
        )
        rt.detached_ops[op_bg] = {
            "tool": "mcp_call_tool",
            "args": {"tool": "mcp_chrome_take_screenshot"},
            "virtual_name": "mcp_chrome_take_screenshot",
            "phase": "exec",
            "schema_mode": "proxy",
        }
        from agent_utils.core.events import IoCompleted

        session.step(IoCompleted(
            op_id=op_bg,
            value=mcp.MCPCallResult(text="MCP TOOL RESULT: chrome/take_screenshot", attachments=(png_att,)),
        ))
        # Not delivered yet while active_llm is set; pending attachment links wait safely.
        self.assertEqual(len(session.state.pending_interrupts), 1)
        self.assertEqual(len(rt.pending_interrupt_attachments), 1)

        # Once LLM finishes and TurnSettled fires, InterruptDelivery delivers & attachments bind.
        session.state.active_llm = None
        session.step(TurnSettled())
        self.assertEqual(session.state.pending_interrupts, [])
        self.assertEqual(rt.pending_interrupt_attachments, [])
        session.render()
        user_msgs = [m for m in session.state.rendered_messages if m.get("role") == "user"]
        self.assertEqual(len(user_msgs), 1)
        self.assertTrue(any(isinstance(p, dict) and p.get("type") == "image_url" for p in user_msgs[0]["content"]))

    def test_detached_failure_and_interrupted_interrupts_respect_shutdown(self):
        session, _ = self._make_sim_session(schema_mode="proxy", batch_deadline_s=0.5)
        session.state.entries.append(Entry(messages=[{"role": "assistant", "content": "waiting"}], index=0, step=1))
        rt = mcp._mcp_runtime(session.state, mcp.MCPCatalog())
        op_fail = session.state.io.submit(mcp.MCPSearchRequest(query="x"), tag="tool")
        rt.detached_ops[op_fail] = {"tool": "mcp_list_tools", "args": {"query": "x"}, "phase": "init", "schema_mode": "proxy"}
        session.step(IoFailed(op_id=op_fail, error=RuntimeError("boom")))
        interrupt_entries = [e for e in session.state.entries if e.system_generated and e.role == "user"]
        self.assertEqual(len(interrupt_entries), 1)
        self.assertIn("[MCP background error: mcp_list_tools(query='x')]", interrupt_entries[0].messages[0]["content"])
        self.assertIn("boom", interrupt_entries[0].messages[0]["content"])

        # Shutdown suppresses spurious interrupted notifications.
        session.state.shutdown = True
        op_shut = session.state.io.submit(mcp.MCPStatusRequest(), tag="tool")
        rt.detached_ops[op_shut] = {"tool": "mcp_status", "args": {}, "phase": "init", "schema_mode": "proxy"}
        session.step(IoInterrupted(op_id=op_shut, reason="quiesce:terminate"))
        self.assertEqual(session.state.pending_interrupts, [])

    def test_interrupt_inserts_blank_line_before_fenced_code_blocks_for_tui_order(self):
        raw = (
            "MCP TOOL RESULT: chrome_devtools/evaluate_script\n"
            "Script ran on page and returned:\n"
            "```json\n"
            '{"slept_ms":10002}\n'
            "```"
        )
        formatted = mcp._format_mcp_interrupt("mcp_1 | mcp_call_tool(mcp_chrome_devtools_evaluate_script)", raw)
        self.assertIn('Script ran on page and returned:\n\n```json\n{"slept_ms":10002}\n```', formatted)
        # Already-spaced fences do not gain duplicate blank lines.
        spaced = "Intro:\n\n```json\n{}\n```"
        self.assertEqual(mcp._ensure_blank_line_before_fences(spaced), spaced)
        # Fence-first body gets a blank line after the [MCP background result: ...] tag.
        fence_first = mcp._format_mcp_interrupt("mcp_1 | mcp_call_tool(foo)", '```json\n{"a":1}\n```')
        self.assertTrue(fence_first.startswith('[MCP background result: mcp_1 | mcp_call_tool(foo)]\n\n```json\n'))
        # Inline triple-backtick spans and 4-space/tab indented lines do not invert fence parity.
        inline_then_fence = "```inline```\nNext:\n```json\n{}\n```"
        self.assertEqual(
            mcp._ensure_blank_line_before_fences(inline_then_fence),
            "```inline```\nNext:\n\n```json\n{}\n```",
        )
        indented = "Header:\n    ```not-a-fence\n\t```also-not\nReal:\n```txt\nhi\n```"
        self.assertEqual(
            mcp._ensure_blank_line_before_fences(indented),
            "Header:\n    ```not-a-fence\n\t```also-not\nReal:\n\n```txt\nhi\n```",
        )

    def test_partial_init_race_and_prepopulated_exec_detach_phase(self):
        # 1) Fast server already populated catalog via MCPCatalogUpdated while rt.initialized is False;
        #    calling mcp_call_tool / mcp_tool_schema for a slow-server tool still triggers MCPInitRequest.
        partial = {"mcp_chrome_take_screenshot": self.shot_vtool}
        session, _ = self._make_sim_session(schema_mode="proxy", batch_deadline_s=1.5, catalog_tools=partial)
        seen: list[str] = []
        sim = SimulationRuntime(session)
        sim.register_handler(mcp.MCPRequest, self._sim_handler(init_delay=0.05, exec_delay=0.05, seen=seen))
        sim.inject(self._assistant_call("mcp_call_tool", {"tool": "mcp_strict_scan", "args": {"target": "/a"}}))
        sim.run_until_idle()
        tc = session.state.last_tool_calls[-1]
        self.assertFalse(tc.error, tc.result)
        self.assertIn("MCP TOOL RESULT: mcp_strict_scan", tc.result)
        self.assertEqual(seen, ["MCPInitRequest", "MCPCallToolRequest"])

        # 2) Pre-populated catalog (e.g. after /reload) with rt.initialized=False: slow exec detaches
        #    with phase='exec' (not 'init') and preserves resolved virtual_name for bare tool calls.
        session2, _ = self._make_sim_session(
            schema_mode="proxy", batch_deadline_s=0.5, catalog_tools=self.discovered_catalog
        )
        sim2 = SimulationRuntime(session2)
        sim2.register_handler(mcp.MCPRequest, self._sim_handler(init_delay=0.05, exec_delay=1.2))
        sim2.inject(self._assistant_call("mcp_call_tool", {"tool": "scan", "server": "strict", "args": {"target": "/b"}}))
        sim2.run_until_idle()
        tc2 = session2.state.last_tool_calls[-1]
        self.assertFalse(tc2.error, tc2.result)
        self.assertIn("still running in the background", tc2.result.lower())
        self.assertNotIn("initializing", tc2.result.lower())
        interrupt_entries = [e for e in session2.state.entries if e.system_generated and e.role == "user"]
        self.assertEqual(len(interrupt_entries), 1)
        self.assertIn("[MCP background result: mcp_1 | mcp_call_tool(mcp_strict_scan)]", interrupt_entries[0].messages[0]["content"])

    def test_multiple_detached_ops_correlate_distinct_invocation_ids(self):
        session, _ = self._make_sim_session(
            schema_mode="proxy", batch_deadline_s=0.4, catalog_tools=self.discovered_catalog
        )
        mcp._mcp_runtime(session.state, mcp.MCPCatalog()).initialized = True
        sim = SimulationRuntime(session)
        sim.register_handler(mcp.MCPRequest, self._sim_handler(init_delay=0.05, exec_delay=1.0))
        sim.inject(InputReceived(message={
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "tc_a",
                    "type": "function",
                    "function": {"name": "mcp_call_tool", "arguments": json.dumps({"tool": "mcp_strict_scan", "args": {"target": "/a"}})},
                },
                {
                    "id": "tc_b",
                    "type": "function",
                    "function": {"name": "mcp_call_tool", "arguments": json.dumps({"tool": "mcp_chrome_take_screenshot", "args": {}})},
                },
            ],
        }))
        sim.run_until_idle()
        tcs = session.state.last_tool_calls
        self.assertEqual(len(tcs), 2)
        self.assertIn("invocation mcp_1", tcs[0].result)
        self.assertIn("invocation mcp_2", tcs[1].result)
        all_interrupt_text = "\n".join(
            [e.messages[0]["content"] for e in session.state.entries if e.system_generated and e.role == "user"]
            + list(session.state.pending_interrupts)
        )
        self.assertIn("mcp_1 | mcp_call_tool(mcp_strict_scan)", all_interrupt_text)
        self.assertIn("mcp_2 | mcp_call_tool(mcp_chrome_take_screenshot)", all_interrupt_text)

    def test_shutdown_suppresses_detached_completion_followup_io_and_attachments(self):
        png_att = mcp.MCPAttachment(media_type="image/png", data=self.png)
        session, _ = self._make_sim_session(
            schema_mode="proxy", batch_deadline_s=0.5, with_attachments=True
        )
        session.state.shutdown = True
        rt = mcp._mcp_runtime(session.state, mcp.MCPCatalog())
        op_init = session.state.io.submit(mcp.MCPInitRequest(), tag="tool")
        rt.detached_ops[op_init] = {
            "tool": "mcp_call_tool",
            "args": {"tool": "mcp_strict_scan", "args": {"target": "/x"}},
            "phase": "init",
            "schema_mode": "proxy",
            "invocation_id": "mcp_1",
        }
        effects = session.step(IoCompleted(op_id=op_init, value=mcp.MCPInitResult(catalog=self.discovered_catalog)))
        self.assertFalse(any(isinstance(getattr(e, "request", None), mcp.MCPCallToolRequest) for e in effects))
        self.assertEqual(session.state.pending_interrupts, [])

        op_call = session.state.io.submit(
            mcp.MCPCallToolRequest(virtual_name="mcp_chrome_take_screenshot", arguments={}), tag="tool"
        )
        rt.detached_ops[op_call] = {
            "tool": "mcp_call_tool",
            "args": {"tool": "mcp_chrome_take_screenshot"},
            "phase": "exec",
            "schema_mode": "proxy",
            "invocation_id": "mcp_2",
        }
        session.step(IoCompleted(
            op_id=op_call,
            value=mcp.MCPCallResult(text="MCP TOOL RESULT: chrome/take_screenshot", attachments=(png_att,)),
        ))
        self.assertEqual(session.state.pending_interrupts, [])
        self.assertEqual(rt.pending_interrupt_attachments, [])
        store = getattr(session.state, "attachment_store", None)
        self.assertEqual(store.linked_attachments() if store is not None else [], [])

    def test_readiness_ready_flushes_attachments_and_session_restored_clears_ephemeral(self):
        png_att = mcp.MCPAttachment(media_type="image/png", data=self.png)
        session, _ = self._make_sim_session(
            schema_mode="proxy", batch_deadline_s=0.5, with_attachments=True, catalog_tools=self.discovered_catalog
        )
        session.state.entries.append(Entry(messages=[{"role": "assistant", "content": "init"}], index=0, step=1))
        session.state.readiness.hold("boot")
        rt = mcp._mcp_runtime(session.state, mcp.MCPCatalog())
        rt.initialized = True
        op_call = session.state.io.submit(
            mcp.MCPCallToolRequest(virtual_name="mcp_chrome_take_screenshot", arguments={}), tag="tool"
        )
        rt.detached_ops[op_call] = {
            "tool": "mcp_call_tool",
            "args": {"tool": "mcp_chrome_take_screenshot"},
            "virtual_name": "mcp_chrome_take_screenshot",
            "phase": "exec",
            "schema_mode": "proxy",
            "invocation_id": "mcp_1",
        }
        session.step(IoCompleted(
            op_id=op_call,
            value=mcp.MCPCallResult(text="MCP TOOL RESULT: chrome/take_screenshot", attachments=(png_att,)),
        ))
        self.assertEqual(len(rt.pending_interrupt_attachments), 1)
        # Delivering on ReadinessReady immediately flushes attachments onto the interrupt entry.
        session.state.readiness.release("boot")
        session.step(ReadinessReady())
        self.assertEqual(rt.pending_interrupt_attachments, [])
        interrupt_entry = session.state.entries[-1]
        self.assertTrue(interrupt_entry.system_generated)
        self.assertEqual(len(session.state.attachment_store.user_attachments(interrupt_entry.index)), 1)

        # SessionRestored clears stale ephemeral runtime fields.
        rt.detached_ops["stale"] = {"tool": "mcp_status"}
        rt.pending_interrupt_attachments.append([{"ref": "x"}])
        rt.active_call_phase["tc"] = ("init", None)
        rt.initialized = True
        session.step(SessionRestored())
        self.assertEqual(rt.detached_ops, {})
        self.assertEqual(rt.pending_interrupt_attachments, [])
        self.assertEqual(rt.active_call_phase, {})
        self.assertFalse(rt.initialized)


if __name__ == "__main__":
    unittest.main()
