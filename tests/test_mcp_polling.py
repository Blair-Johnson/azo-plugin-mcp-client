"""Tests for deferred background MCP discovery polling and live interval setting."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from agent_utils.core.events import InputReceived
from agent_utils.runtime.loop import Runtime

from test_mcp_gating import build_mcp_session, mcp


def _wait_until(predicate, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


class DiscoveryIntervalParsingTests(unittest.TestCase):
    def test_defaults_clamping_and_rejections(self):
        default = mcp._DEFAULT_DISCOVERY_POLL_SECONDS
        self.assertEqual(default, 120.0)
        for bad in (None, "nope", True, False, -1, -10, float("nan"), float("inf"), float("-inf")):
            self.assertEqual(mcp._parse_discovery_interval(bad), default)
        self.assertEqual(mcp._parse_discovery_interval(0), 0.0)
        self.assertEqual(mcp._parse_discovery_interval("0"), 0.0)
        self.assertEqual(mcp._parse_discovery_interval(5), 10.0)
        self.assertEqual(mcp._parse_discovery_interval(99_999), 3600.0)
        self.assertEqual(mcp._parse_discovery_interval("45"), 45.0)


class BackgroundPollingTests(unittest.TestCase):
    def _stub_registry(self):
        reg = mcp.MCPClientRegistry()
        loads: list[bool] = []
        polls: list[int] = []
        reg._load_config = lambda force=False: loads.append(bool(force))
        reg._discover_all = lambda: polls.append(1)
        return reg, loads, polls

    def test_polling_is_deferred_until_first_mcp_tool_call(self):
        reg, loads, polls = self._stub_registry()
        reg._poll_interval_seconds = 0.05
        session, _, driver = build_mcp_session(reg, batch_deadline_s=None, schema_mode="proxy")
        with Runtime(session, drivers=[driver]) as rt:
            session.render()
            time.sleep(0.05)
            # No polling thread or discovery until an MCP tool is actually used.
            self.assertIsNone(reg._poll_thread)
            self.assertFalse(reg._initial_discovery_done)
            self.assertEqual(polls, [])

            rt.post(InputReceived(message={
                "role": "assistant",
                "content": "",
                "tool_calls": [{"id": "tc1", "type": "function", "function": {"name": "mcp_status", "arguments": "{}"}}],
            }))
            self.assertTrue(rt.step_once(timeout=1.0))
            self.assertTrue(rt.step_once(timeout=2.0))
            self.assertTrue(reg._initial_discovery_done)
            self.assertIn(True, loads)
            thread = reg._poll_thread
            self.assertIsNotNone(thread)
            self.assertTrue(thread.daemon)
            self.assertTrue(_wait_until(lambda: bool(polls)))
        self.assertFalse(thread.is_alive())

    def test_close_stops_poller_and_prevents_restart(self):
        reg, loads, polls = self._stub_registry()
        reg.begin_polling()
        thread = reg._poll_thread
        self.assertTrue(_wait_until(lambda: bool(polls)))
        reg.close_all()
        self.assertFalse(thread.is_alive())
        reg.begin_polling()
        self.assertFalse(thread.is_alive())
        self.assertEqual(loads, [True])

    def test_periodic_interval_and_live_set_poll_interval_wake(self):
        reg, loads, polls = self._stub_registry()
        reg._poll_interval_seconds = 0.05
        reg.begin_polling()
        try:
            self.assertTrue(_wait_until(lambda: len(polls) >= 3))
        finally:
            reg.close_all()
        self.assertEqual(loads[0], True)
        self.assertNotIn(True, loads[1:])

        # Live interval update interrupts a long sleep immediately.
        reg2, _, polls2 = self._stub_registry()
        reg2._poll_interval_seconds = 3600.0
        reg2.begin_polling()
        try:
            self.assertTrue(_wait_until(lambda: len(polls2) == 1))
            reg2.set_poll_interval(10.0)
            self.assertTrue(_wait_until(lambda: len(polls2) >= 2))
        finally:
            reg2.close_all()

    def test_non_immediate_polling_loads_configured_interval_and_no_self_wake(self):
        with tempfile.TemporaryDirectory() as d:
            cfg_path = Path(d) / "mcp.json"
            cfg_path.write_text(json.dumps({"mcpServers": {}, "discovery_interval_seconds": 3600}))
            reg = mcp.MCPClientRegistry()
            polls: list[int] = []
            reg._discover_all = lambda: polls.append(1)
            with patch.object(mcp, "_default_config_path", lambda: cfg_path):
                # begin_polling(immediate=False) loads config before initial wait.
                reg.begin_polling(immediate=False)
                try:
                    self.assertTrue(_wait_until(lambda: reg._poll_interval_seconds == 3600.0))
                    time.sleep(0.05)
                    self.assertEqual(polls, [])
                finally:
                    reg.close_all()

            # A disk interval change loaded by the poller on tick 2+ must not self-wake
            # into an immediate duplicate poll.
            reg2 = mcp.MCPClientRegistry()
            polls2: list[int] = []
            reg2._discover_all = lambda: polls2.append(1)
            with patch.object(mcp, "_default_config_path", lambda: cfg_path):
                reg2.begin_polling(immediate=True)
                try:
                    self.assertTrue(_wait_until(lambda: len(polls2) == 1))
                    cfg_path.write_text(json.dumps({"mcpServers": {}, "discovery_interval_seconds": 1800}))
                    reg2._last_config_check = 0.0
                    reg2._poll_wake.set()
                    self.assertTrue(_wait_until(lambda: len(polls2) == 2))
                    time.sleep(0.08)
                    self.assertEqual(len(polls2), 2)  # no immediate back-to-back tick 3
                    self.assertEqual(reg2._poll_interval_seconds, 1800.0)
                finally:
                    reg2.close_all()

    def test_discovery_interval_rollback_restores_poller_interval(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "mcp_servers.json"
            path.write_text(json.dumps({"mcpServers": {}, "discovery_interval_seconds": 15}))
            with patch.object(mcp, "_default_config_path", lambda: path), patch.object(
                mcp, "_user_config_dir", lambda: Path(d) / "empty"
            ):
                box = mcp._load_config_box()
                submitted: list[mcp.MCPSyncCatalogRequest] = []
                rollbacks: list = []

                class _Ctx:
                    def submit_persist_io(self, req, *, rollback=None, timeout=None):
                        del req, timeout
                        if rollback is not None:
                            rollbacks.append(rollback)
                        return "op_persist"

                    def submit_io(self, req, *, tag="settings"):
                        del tag
                        submitted.append(req)
                        return "op_sync"

                mcp._set_discovery_interval(box, 3600, _Ctx())
                self.assertEqual(len(submitted), 1)
                self.assertEqual(submitted[-1].discovery_interval_seconds, 3600.0)
                self.assertEqual(len(rollbacks), 1)
                # Simulate StoreUpdate failure triggering rollback.
                rollbacks[0]()
                self.assertEqual(len(submitted), 2)
                self.assertEqual(submitted[-1].discovery_interval_seconds, 15.0)

    def test_zero_discovery_interval_disables_and_re_enables_polling(self):
        reg, _, polls = self._stub_registry()
        reg._poll_interval_seconds = 0.0
        reg._initial_discovery_done = True
        try:
            reg.begin_polling(immediate=True)
            self.assertIsNone(reg._poll_thread)
            self.assertEqual(polls, [])
            # Live re-enable starts poller once initial discovery already ran.
            reg.set_poll_interval(10.0)
            self.assertIsNotNone(reg._poll_thread)
            self.assertTrue(reg._poll_thread.is_alive())
            # Live disable parks poller without issuing additional polls.
            reg.set_poll_interval(0.0)
            time.sleep(0.05)
            self.assertEqual(polls, [])
        finally:
            reg.close_all()

    def test_unchanged_rediscovery_does_not_emit_catalog_change(self):
        emits: list[dict] = []
        reg = mcp.MCPClientRegistry(on_catalog_change=lambda snap: emits.append(snap))
        reg._servers["fake"] = mcp.MCPServerConfig(name="fake", command="unused")
        client = Mock()
        client.list_tools.return_value = [{"name": "ping", "description": "Ping", "inputSchema": {"type": "object"}}]
        reg._clients["fake"] = client
        try:
            reg._discover_server("fake", force=True)
            self.assertEqual(len(emits), 1)
            reg._discover_server("fake", force=True)
            self.assertEqual(len(emits), 1)  # unchanged -> no spurious emit
            client.list_tools.return_value = [{"name": "ping", "description": "Updated", "inputSchema": {"type": "object"}}]
            reg._discover_server("fake", force=True)
            self.assertEqual(len(emits), 2)  # drifted -> emits
        finally:
            reg.close_all()

    def test_config_setting_roundtrip_and_sync_request_wakes_poller_without_disk_race(self):
        from test_settings import build_settings_session, dispatch_settings, edit

        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            cfg_dir = root / "plugin-configs" / "azo-plugin-mcp-client"
            cfg_dir.mkdir(parents=True)
            path = cfg_dir / "mcp_servers.json"
            path.write_text(json.dumps({
                "mcpServers": {"fake": {"enabled": True, "command": "unused"}},
                "discovery_interval_seconds": 3600,
            }))
            old = os.environ.pop("AZO_MCP_CONFIG", None)
            try:
                with patch.dict(os.environ, {"AGENT_ZOO_HOME": str(root)}):
                    session, _ = build_settings_session()
                    listing = dispatch_settings(session, action="list")
                    row = next(r for r in listing["settings"] if r["key"] == "mcp.discovery_interval_seconds")
                    self.assertEqual(row["value"], 3600)
                    self.assertEqual(row["zero_label"], "Disabled")

                    res = edit(session, listing, "discovery_interval_seconds", 15)
                    self.assertTrue(res["ok"], res)
                    self.assertEqual(json.loads(path.read_text())["discovery_interval_seconds"], 15)

                    res0 = edit(session, res, "discovery_interval_seconds", 0)
                    self.assertTrue(res0["ok"], res0)
                    self.assertEqual(json.loads(path.read_text())["discovery_interval_seconds"], 0)

                    # Invalid edits rejected without mutating disk.
                    self.assertFalse(edit(session, res0, "discovery_interval_seconds", True)["ok"])
                    self.assertFalse(edit(session, res0, "discovery_interval_seconds", 5)["ok"])
                    self.assertFalse(edit(session, res0, "discovery_interval_seconds", 15.5)["ok"])
                    self.assertEqual(json.loads(path.read_text())["discovery_interval_seconds"], 0)

                # Even if disk still holds 3600s (StoreUpdate not yet flushed),
                # MCPSyncCatalogRequest(discovery_interval_seconds=10.0) wakes the poller.
                path.write_text(json.dumps({"mcpServers": {}, "discovery_interval_seconds": 3600}))
                reg = mcp.MCPClientRegistry()
                polls: list[int] = []
                reg._discover_all = lambda: polls.append(1)
                driver = mcp.MCPClientDriver(registry=reg)
                with patch.object(mcp, "_default_config_path", lambda: path):
                    try:
                        reg.begin_polling()
                        self.assertTrue(_wait_until(lambda: len(polls) == 1))
                        driver.execute(mcp.MCPSyncCatalogRequest(force=True, discovery_interval_seconds=10.0))
                        self.assertEqual(reg._poll_interval_seconds, 10.0)
                        self.assertTrue(_wait_until(lambda: len(polls) >= 2))
                    finally:
                        driver.close()
            finally:
                if old is not None:
                    os.environ["AZO_MCP_CONFIG"] = old

    def test_deferred_polling_populates_catalog_after_mcp_status_e2e(self):
        from test_mcp_protocol import FAKE_SERVER

        with tempfile.TemporaryDirectory() as directory:
            wire_path = Path(directory) / "wire.jsonl"
            cfg_path = Path(directory) / "mcp.json"
            options = {"era": "modern", "call_result": {"content": [{"type": "text", "text": "ok"}]}}
            cfg_path.write_text(json.dumps({"mcpServers": {"fake": {
                "command": sys.executable,
                "args": ["-u", "-c", FAKE_SERVER, json.dumps(options), str(wire_path)],
                "enabled": True,
                "timeout_seconds": 2,
            }}}))
            reg = mcp.MCPClientRegistry()
            session, _, driver = build_mcp_session(reg, batch_deadline_s=None, schema_mode="proxy")
            with patch.object(mcp, "_default_config_path", lambda: cfg_path):
                with Runtime(session, drivers=[driver]) as rt:
                    session.render()
                    surface_before = dict(session.state.tool_schemas)
                    self.assertEqual(reg.virtual_tools, {})
                    rt.post(InputReceived(message={
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{"id": "tc_s", "type": "function", "function": {"name": "mcp_status", "arguments": "{}"}}],
                    }))
                    self.assertTrue(rt.step_once(timeout=1.0))
                    # Discovery emits MCPCatalogUpdated and MCPStatusRequest emits IoCompleted.
                    for _ in range(5):
                        if session.state.last_tool_calls:
                            break
                        rt.step_once(timeout=5.0)
                    self.assertTrue(session.state.last_tool_calls)
                    tc = session.state.last_tool_calls[-1]
                    self.assertFalse(tc.error, tc.result)
                    self.assertIn("fake: connected", tc.result)
                    self.assertIn("2 tools", tc.result)
                    self.assertEqual(len(reg.virtual_tools), 2)
                    self.assertEqual(session.state.tool_schemas, surface_before)


if __name__ == "__main__":
    unittest.main()
