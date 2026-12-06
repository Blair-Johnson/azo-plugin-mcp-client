"""Proxy-mode (frozen tool surface) tests for the MCP client plugin."""
from __future__ import annotations

import json
import random
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from agent_utils.core.events import InputReceived, SessionRestored
from agent_utils.core.state import Entry
from agent_utils.runtime.loop import Runtime
from agent_utils.storage.serialization import capture_session_document, restore_session_document

from test_mcp_gating import build_mcp_session, mcp, run_tool_call, tool

PROXY_SURFACE = {"mcp_status", "search_mcp", "mcp_schema", "invoke_mcp"}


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
        found = self._call("search_mcp", query="inspect")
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

        res = self._call("invoke_mcp", tool="mcp_rea_inspect", args={"path": "/x"})
        self.assertFalse(res.error, res.result)
        self.assertIn("MCP TOOL RESULT: rea/inspect", res.result)
        self.registry._clients["rea"].call_tool.assert_called_once_with("inspect", {"path": "/x"})

        # Server name with uppercase/punctuation is normalized via _clean_token.
        res2 = self._call("invoke_mcp", tool="inspect", server="Other Srv!", args={"path": "/y"})
        self.assertFalse(res2.error, res2.result)
        self.assertIn("MCP TOOL RESULT: other_srv/inspect", res2.result)

        # Ambiguous, wrong server, unknown, bad shapes.
        amb = self._call("invoke_mcp", tool="inspect")
        self.assertTrue(amb.error)
        self.assertIn("ambiguous", amb.result)
        wrong = self._call("invoke_mcp", tool="mcp_rea_inspect", server="Other Srv!")
        self.assertTrue(wrong.error)
        self.assertIn("belongs to server 'rea'", wrong.result)
        unk = self._call("invoke_mcp", tool="mcp_nope")
        self.assertTrue(unk.error)
        self.assertIn("search_mcp", unk.result)
        self.assertTrue(self._call("invoke_mcp", tool="").error)
        self.assertTrue(self._call("invoke_mcp", tool="mcp_rea_inspect", args=["bad"]).error)

    def test_invoke_validation_dedup_compaction_forget_and_drift(self):
        # First invalid call diagnoses and dumps schema.
        r1 = self._call("invoke_mcp", tool="mcp_strict_scan", args={"mode": "fast"})
        self.assertTrue(r1.error)
        self.assertIn("target", r1.result)
        self.assertIn("SCHEMA_SENTINEL_TARGET", r1.result)
        idx1 = self._dumps()["mcp_strict_scan"]["entry"]

        # Second invalid call in same visible context suppresses schema.
        r2 = self._call("invoke_mcp", tool="mcp_strict_scan", args={"mode": "fast"})
        self.assertTrue(r2.error)
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", r2.result)
        self.assertIn("already in the current context", r2.result)

        # Inactive/error handoff does not re-dump.
        self._install_handoff(source_end=idx1, tail_start=idx1 + 1, error="failed")
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", self._call("invoke_mcp", tool="mcp_strict_scan", args={}).result)
        self._install_handoff(source_end=idx1, tail_start=idx1)  # source_end >= tail_start -> inactive
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", self._call("invoke_mcp", tool="mcp_strict_scan", args={}).result)

        # Active compaction handoff removing dump triggers re-dump.
        self._install_handoff(source_end=idx1, tail_start=idx1 + 1)
        r3 = self._call("invoke_mcp", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r3.result)
        idx2 = self._dumps()["mcp_strict_scan"]["entry"]
        self.assertGreater(idx2, idx1)

        # Marking that entry forgotten triggers re-dump even without new compaction.
        self.session.state.entries[idx2].forgotten = True
        r4 = self._call("invoke_mcp", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r4.result)

        # Background schema drift invalidates hash and re-dumps updated schema.
        self.registry._install_virtual_tools("strict", [strict_tool(extra_required=("fmt",))])
        self.catalog.update(self.registry.virtual_tools)
        r5 = self._call("invoke_mcp", tool="mcp_strict_scan", args={"target": "/bin/ls"})
        self.assertTrue(r5.error)
        self.assertIn("SCHEMA_SENTINEL_FMT", r5.result)

    def test_schema_dump_visibility_handles_undo_sparse_index_and_reuse(self):
        r1 = self._call("invoke_mcp", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r1.result)
        idx = self._dumps()["mcp_strict_scan"]["entry"]

        # /undo truncating entries below the recorded index invalidates visibility.
        self.session.state.entries = self.session.state.entries[:idx]
        r2 = self._call("invoke_mcp", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r2.result)

        # Reused index occupied by an unrelated user entry does not suppress dump.
        self.session.state.entries = [Entry(messages=[{"role": "user", "content": "hi"}], index=idx, step=1)]
        self._dumps()["mcp_strict_scan"]["entry"] = idx
        r3 = self._call("invoke_mcp", tool="mcp_strict_scan", args={})
        self.assertIn("SCHEMA_SENTINEL_TARGET", r3.result)

        # Sparse / non-positional Entry.index is matched by Entry.index, not list pos.
        last_entry = self.session.state.entries[-1]
        last_entry.index = 99
        self._dumps()["mcp_strict_scan"]["entry"] = 99
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", self._call("invoke_mcp", tool="mcp_strict_scan", args={}).result)
        last_entry.forgotten = True
        self.assertIn("SCHEMA_SENTINEL_TARGET", self._call("invoke_mcp", tool="mcp_strict_scan", args={}).result)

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
        res = self._call("invoke_mcp", tool="mcp_strict_huge", args={})
        self.assertTrue(res.error)
        self.assertIn("truncated; call mcp_schema for the full schema", res.result)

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
                    "function": {"name": "invoke_mcp", "arguments": json.dumps({"tool": "mcp_rea_inspect", "args": {"path": "/z"}})},
                }],
            }))
            self.assertTrue(rt.step_once(timeout=1.0))
            self.assertTrue(rt.step_once(timeout=2.0))
            tc = self.session.state.last_tool_calls[-1]
            self.assertFalse(tc.error, tc.result)
            self.assertIn("rt-ok", tc.result)

    def test_mcp_schema_strips_dedups_and_shares_budget(self):
        res = self._call("mcp_schema", tools=[" mcp_strict_scan ", "mcp_strict_scan", "mcp_nope"])
        self.assertFalse(res.error, res.result)
        self.assertEqual(res.result.count("strict/scan"), 1)
        self.assertIn("Unknown MCP tool(s): mcp_nope", res.result)
        self.assertEqual(set(self._dumps()), {"mcp_strict_scan"})
        # invoke_mcp now suppresses schema dump.
        inv = self._call("invoke_mcp", tool="mcp_strict_scan", args={})
        self.assertTrue(inv.error)
        self.assertNotIn("SCHEMA_SENTINEL_TARGET", inv.result)
        # All-unknown or bad shape -> error.
        self.assertTrue(self._call("mcp_schema", tools=["mcp_nope"]).error)
        self.assertTrue(self._call("mcp_schema", tools=[]).error)
        self.assertTrue(self._call("mcp_schema", tools="mcp_strict_scan").error)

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
        res = self._call("invoke_mcp", tool="mcp_rea_inspect", args={"path": "/x"})
        self.assertTrue(res.error)
        self.assertIn("backend failed", res.result)


class ProxyDurabilityAndDstTests(unittest.TestCase):
    def setUp(self):
        self.registry, self.session, self.catalog, self.driver = make_proxy_fixture()
        self.addCleanup(self.registry.close_all)

    def test_schema_dumps_roundtrip_and_v1_migration(self):
        run_tool_call(self.session, self.driver, "invoke_mcp", tool="mcp_strict_scan", args={})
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
        self.assertIsInstance(mcp.fuzz_tool_args("invoke_mcp", rng, self.session.state), dict)
        self.assertIsInstance(mcp.fuzz_tool_args("mcp_schema", rng, self.session.state), dict)

        run_tool_call(self.session, self.driver, "invoke_mcp", tool="mcp_strict_scan", args={})
        mcp.check_invariants(self.session)
        # Proxy mode invariant rejects leaked owned endpoints.
        self.session.state.tool_schemas["mcp_rea_inspect"] = {
            "available": True,
            "schema": {"type": "function", "function": {"name": "mcp_rea_inspect", "description": "[MCP:rea/inspect]"}},
            "mcp_endpoint": True,
        }
        with self.assertRaises(AssertionError):
            mcp.check_invariants(self.session)


if __name__ == "__main__":
    unittest.main()
