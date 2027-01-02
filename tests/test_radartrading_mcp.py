from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import sqlite3
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from typing import Any

import numpy as np
import pandas as pd

from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from tools import radartrading_mcp

REPO_ROOT = Path(__file__).resolve().parents[1]
MCP_SCRIPT = REPO_ROOT / "tools" / "radartrading_mcp.py"
PLUGIN_DIR = REPO_ROOT / ".agents" / "plugins" / "radartrading-ops"
PLUGIN_JSON = PLUGIN_DIR / "plugin.json"
MCP_CONFIG_JSON = PLUGIN_DIR / "mcp_config.json"


def _insert_open_position(
    db_path: Path,
    *,
    position_id: str,
    symbol: str,
    side: str,
    volume: float,
    entry_price: float,
    stop_loss: float,
    take_profit: float,
    origin: str | None = None,
    opened_at_msc: int = 1_765_000_000_000,
) -> None:
    store = PaperStore(db_path)
    store.initialize(initial_balance=Decimal("4000"), leverage=500)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "INSERT INTO open_positions (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, opened_at_msc, margin_used) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                position_id,
                symbol,
                side,
                str(volume),
                str(entry_price),
                str(stop_loss),
                str(take_profit),
                opened_at_msc,
                "10.0",
            ),
        )
        if origin is not None:
            conn.execute(
                "INSERT INTO paper_position_owners (position_id, origin, cycle_id, fill_index) VALUES (?, ?, NULL, 1)",
                (position_id, origin),
            )
        conn.commit()
    finally:
        conn.close()


def _make_trade(
    *,
    flow_id: str,
    symbol: str,
    side: str,
    entry_utc: str,
    exit_utc: str,
    entry: float,
    sl: float,
    tp: float,
    outcome: str,
    r_mult: float,
    tick_exact: bool = True,
) -> dict[str, Any]:
    return {
        "symbol": symbol,
        "flow_id": flow_id,
        "side": side,
        "entry_utc": entry_utc,
        "exit_utc": exit_utc,
        "entry": entry,
        "sl": sl,
        "final_sl": sl,
        "tp": tp,
        "final_tp": tp,
        "exit_px": tp if r_mult > 0 else sl,
        "risk": abs(entry - sl),
        "volume": 0.1,
        "outcome": outcome,
        "r_mult": r_mult,
        "tick_exact": tick_exact,
        "note": "order_block",
        "lifecycle_note": "",
    }


def _write_manifest(path: Path, trades: list[dict[str, Any]], start_utc: str = "2026-11-01T00:00:00+00:00") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "schema_version": 1,
        "run_id": path.stem,
        "start_utc": start_utc,
        "trades": trades,
    }
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path


def _seed_workspace_fixture(root: Path) -> dict[str, Path]:
    ohlcv_dir = root / "data" / "parquet_ohlcv"
    ohlcv_store = ParquetOHLCVStore(str(ohlcv_dir))
    start_bar = pd.Timestamp("2026-11-10T00:00:00+00:00")
    rows_5m: list[dict[str, Any]] = []
    px = 2600.0
    for idx in range(360):
        ts = start_bar + pd.Timedelta(minutes=5 * idx)
        open_p = px + float(8.0 * np.sin(idx / 6.0))
        close_p = px + float(8.0 * np.sin((idx + 1) / 6.0))
        rows_5m.append(
            {
                "datetime": ts,
                "open": round(open_p, 2),
                "high": round(max(open_p, close_p) + 2.5, 2),
                "low": round(min(open_p, close_p) - 2.5, 2),
                "close": round(close_p, 2),
                "volume": 100.0,
            }
        )
    ohlcv_store.save_frame("5min", "XAUUSDc", pd.DataFrame(rows_5m))

    entry_buy_ts = pd.Timestamp("2026-11-10T18:22:00+00:00")
    exit_buy_ts = pd.Timestamp("2026-11-10T18:30:00+00:00")
    entry_sell_ts = pd.Timestamp("2026-11-10T20:37:00+00:00")
    exit_sell_ts = pd.Timestamp("2026-11-10T20:50:00+00:00")

    ticks_dir = root / "data" / "parquet_ticks" / "XAUUSDc"
    ticks_dir.mkdir(parents=True, exist_ok=True)
    en_b_ms = int(entry_buy_ts.timestamp() * 1000)
    ex_b_ms = int(exit_buy_ts.timestamp() * 1000)
    en_s_ms = int(entry_sell_ts.timestamp() * 1000)
    ex_s_ms = int(exit_sell_ts.timestamp() * 1000)
    pd.DataFrame(
        [
            {"time_msc": en_b_ms + 1000, "bid": 2604.0, "ask": 2604.3},
            {"time_msc": ex_b_ms - 1000, "bid": 2590.0, "ask": 2590.3},
            {"time_msc": ex_b_ms + 60_000, "bid": 2588.0, "ask": 2588.3},
            {"time_msc": ex_b_ms + 300_000, "bid": 2615.0, "ask": 2615.3},
            {"time_msc": en_s_ms + 1000, "bid": 2595.7, "ask": 2596.0},
            {"time_msc": ex_s_ms - 1000, "bid": 2616.7, "ask": 2617.0},
        ]
    ).to_parquet(ticks_dir / "20261110.parquet", index=False)

    xray_manifest = _write_manifest(
        root / "scratch" / "run_xray.json",
        [
            _make_trade(
                flow_id="X2",
                symbol="XAUUSDc",
                side="buy",
                entry_utc=entry_buy_ts.isoformat(),
                exit_utc=exit_buy_ts.isoformat(),
                entry=2602.0,
                sl=2590.0,
                tp=2618.0,
                outcome="SL",
                r_mult=-1.0,
            ),
            _make_trade(
                flow_id="X2",
                symbol="XAUUSDc",
                side="sell",
                entry_utc=entry_sell_ts.isoformat(),
                exit_utc=exit_sell_ts.isoformat(),
                entry=2605.0,
                sl=2617.0,
                tp=2589.0,
                outcome="SL",
                r_mult=-1.0,
            ),
        ],
        start_utc="2026-11-10T00:00:00+00:00",
    )

    base_dt = datetime(2026, 11, 1, 8, 0, tzinfo=timezone.utc)
    grad_trades: list[dict[str, Any]] = []
    for i in range(16):
        is_win = (i % 4) != 0
        grad_trades.append(
            _make_trade(
                flow_id="X2",
                symbol="XAUUSDc",
                side="buy",
                entry_utc=(base_dt + timedelta(days=i)).isoformat(),
                exit_utc=(base_dt + timedelta(days=i, hours=2)).isoformat(),
                entry=2650.0,
                sl=2640.0,
                tp=2665.0,
                outcome="TP" if is_win else "SL",
                r_mult=1.5 if is_win else -1.0,
                tick_exact=True,
            )
        )
    grad_manifest = _write_manifest(root / "scratch" / "run_grad.json", grad_trades)

    ab_base_trades = [
        _make_trade(
            flow_id="X2",
            symbol="XAUUSDc",
            side="buy",
            entry_utc=(base_dt + timedelta(days=1)).isoformat(),
            exit_utc=(base_dt + timedelta(days=1, hours=1)).isoformat(),
            entry=2650.0,
            sl=2640.0,
            tp=2665.0,
            outcome="TP",
            r_mult=1.5,
        ),
        _make_trade(
            flow_id="X2",
            symbol="XAUUSDc",
            side="sell",
            entry_utc=(base_dt + timedelta(days=2)).isoformat(),
            exit_utc=(base_dt + timedelta(days=2, hours=1)).isoformat(),
            entry=2650.0,
            sl=2660.0,
            tp=2635.0,
            outcome="SL",
            r_mult=-1.0,
        ),
        _make_trade(
            flow_id="X2",
            symbol="XAUUSDc",
            side="buy",
            entry_utc=(base_dt + timedelta(days=8)).isoformat(),
            exit_utc=(base_dt + timedelta(days=8, hours=1)).isoformat(),
            entry=2650.0,
            sl=2640.0,
            tp=2665.0,
            outcome="TP",
            r_mult=1.5,
        ),
        _make_trade(
            flow_id="X2",
            symbol="XAUUSDc",
            side="sell",
            entry_utc=(base_dt + timedelta(days=9)).isoformat(),
            exit_utc=(base_dt + timedelta(days=9, hours=1)).isoformat(),
            entry=2650.0,
            sl=2660.0,
            tp=2635.0,
            outcome="SL",
            r_mult=-1.0,
        ),
        _make_trade(
            flow_id="B1",
            symbol="BTCUSDc",
            side="buy",
            entry_utc=(base_dt + timedelta(days=1)).isoformat(),
            exit_utc=(base_dt + timedelta(days=1, hours=1)).isoformat(),
            entry=95000.0,
            sl=94500.0,
            tp=95800.0,
            outcome="TP",
            r_mult=1.6,
        ),
        _make_trade(
            flow_id="B1",
            symbol="BTCUSDc",
            side="sell",
            entry_utc=(base_dt + timedelta(days=3)).isoformat(),
            exit_utc=(base_dt + timedelta(days=3, hours=1)).isoformat(),
            entry=95000.0,
            sl=95500.0,
            tp=94200.0,
            outcome="SL",
            r_mult=-1.0,
        ),
        _make_trade(
            flow_id="B1",
            symbol="BTCUSDc",
            side="buy",
            entry_utc=(base_dt + timedelta(days=9)).isoformat(),
            exit_utc=(base_dt + timedelta(days=9, hours=1)).isoformat(),
            entry=95000.0,
            sl=94500.0,
            tp=95800.0,
            outcome="TP",
            r_mult=1.6,
        ),
        _make_trade(
            flow_id="B1",
            symbol="BTCUSDc",
            side="sell",
            entry_utc=(base_dt + timedelta(days=10)).isoformat(),
            exit_utc=(base_dt + timedelta(days=10, hours=1)).isoformat(),
            entry=95000.0,
            sl=95500.0,
            tp=94200.0,
            outcome="SL",
            r_mult=-1.0,
        ),
    ]
    ab_cand_good_trades = [
        ab_base_trades[0],
        ab_base_trades[2],
        ab_base_trades[4],
        ab_base_trades[6],
    ]
    ab_cand_bad_trades = [
        ab_base_trades[1],
        ab_base_trades[3],
    ]

    base_manifest = _write_manifest(root / "scratch" / "ab_base.json", ab_base_trades)
    cand_good_manifest = _write_manifest(root / "scratch" / "ab_cand_good.json", ab_cand_good_trades)
    cand_bad_manifest = _write_manifest(root / "scratch" / "ab_cand_bad.json", ab_cand_bad_trades)

    return {
        "xray_manifest": xray_manifest,
        "grad_manifest": grad_manifest,
        "base_manifest": base_manifest,
        "cand_good_manifest": cand_good_manifest,
        "cand_bad_manifest": cand_bad_manifest,
    }


class _StdioMcpClient:
    def __init__(self, cmd: list[str], *, env: dict[str, str], cwd: Path) -> None:
        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
            cwd=str(cwd),
            env=env,
        )

    def send_raw_line(self, raw_line: str) -> None:
        assert self.proc.stdin is not None
        self.proc.stdin.write(raw_line + "\n")
        self.proc.stdin.flush()

    def send_json(self, obj: Any) -> None:
        self.send_raw_line(json.dumps(obj, ensure_ascii=False))

    def read_json(self) -> Any:
        assert self.proc.stdout is not None
        line = self.proc.stdout.readline()
        if not line:
            stderr_txt = self.proc.stderr.read() if self.proc.stderr else ""
            raise RuntimeError(f"MCP server closed stdout unexpectedly. stderr={stderr_txt}")
        return json.loads(line)

    def request(self, req_id: int | str, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            payload["params"] = params
        self.send_json(payload)
        resp = self.read_json()
        assert isinstance(resp, dict)
        return resp

    def notify(self, method: str, params: dict[str, Any] | None = None) -> None:
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        self.send_json(payload)

    def close(self) -> tuple[int, str]:
        if self.proc.stdin and not self.proc.stdin.closed:
            self.proc.stdin.close()
        rc = self.proc.wait(timeout=15)
        stderr_txt = self.proc.stderr.read() if self.proc.stderr else ""
        if self.proc.stdout and not self.proc.stdout.closed:
            self.proc.stdout.close()
        if self.proc.stderr and not self.proc.stderr.closed:
            self.proc.stderr.close()
        return rc, stderr_txt


class RadarTradingMcpServerTests(unittest.TestCase):
    def test_stdio_end_to_end_lifecycle_all_5_tools_and_error_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixtures = _seed_workspace_fixture(root)
            x2_db = root / "data" / "xau_x2_paper_trading.sqlite3"
            _insert_open_position(
                x2_db,
                position_id="pos_x2_open_1",
                symbol="XAUUSDc",
                side="buy",
                volume=0.05,
                entry_price=2650.0,
                stop_loss=2638.0,
                take_profit=2668.0,
                origin="auto_x2",
            )

            env = dict(os.environ)
            env["RADARTRADING_ROOT"] = str(root)
            env["PYTHONIOENCODING"] = "utf-8"
            env["PYTHONUNBUFFERED"] = "1"

            client = _StdioMcpClient(
                [sys.executable, str(MCP_SCRIPT)],
                env=env,
                cwd=REPO_ROOT,
            )
            try:
                init_2024 = client.request(
                    1,
                    "initialize",
                    {
                        "protocolVersion": "2024-11-05",
                        "capabilities": {},
                        "clientInfo": {"name": "unit-test", "version": "1.0"},
                    },
                )
                self.assertEqual(init_2024["id"], 1)
                self.assertEqual(init_2024["result"]["protocolVersion"], "2024-11-05")
                self.assertIn("tools", init_2024["result"]["capabilities"])
                self.assertEqual(init_2024["result"]["serverInfo"]["name"], "radartrading-ops-mcp")

                init_2025 = client.request(
                    2,
                    "initialize",
                    {"protocolVersion": "2025-03-26"},
                )
                self.assertEqual(init_2025["result"]["protocolVersion"], "2025-03-26")

                init_fallback = client.request(
                    3,
                    "initialize",
                    {"protocolVersion": "2099-01-01"},
                )
                self.assertEqual(init_fallback["result"]["protocolVersion"], "2025-03-26")

                client.notify("notifications/initialized")
                client.notify("notifications/cancelled", {"requestId": 999})

                pong = client.request(4, "ping")
                self.assertEqual(pong, {"jsonrpc": "2.0", "id": 4, "result": {}})

                tools_resp = client.request(5, "tools/list")
                tools_list = tools_resp["result"]["tools"]
                tool_names = [t["name"] for t in tools_list]
                self.assertEqual(
                    tool_names,
                    [
                        "radartrading_get_roster_ssot",
                        "radartrading_check_open_positions",
                        "radartrading_evaluate_graduation_gates",
                        "radartrading_inspect_trade_xray",
                        "radartrading_apply_verified_update",
                        "radartrading_run_parity_drift_audit",
                        "radartrading_compare_manifests",
                        "radartrading_run_backtest",
                        "radartrading_bus_digest",
                        "radartrading_bus_flow_cards",
                        "radartrading_bus_detail",
                        "radartrading_bus_tasks",
                        "radartrading_boss_audit",
                        "radartrading_boss_pit_payload",
                        "radartrading_boss_replay",
                    ],
                )
                for t_def in tools_list:
                    self.assertTrue(str(t_def.get("description") or "").strip())
                    schema = t_def["inputSchema"]
                    self.assertEqual(schema["type"], "object")
                    self.assertIn("properties", schema)
                    self.assertFalse(schema.get("additionalProperties", True))

                roster_all_resp = client.request(
                    6,
                    "tools/call",
                    {"name": "radartrading_get_roster_ssot", "arguments": {}},
                )
                self.assertFalse(roster_all_resp["result"]["isError"])
                roster_all = json.loads(roster_all_resp["result"]["content"][0]["text"])
                self.assertEqual(len(roster_all["flows"]), 34)
                self.assertEqual(roster_all["total_open_positions"], 1)

                roster_open_resp = client.request(
                    7,
                    "tools/call",
                    {"name": "radartrading_get_roster_ssot", "arguments": {"only_open": True}},
                )
                self.assertFalse(roster_open_resp["result"]["isError"])
                roster_open = json.loads(roster_open_resp["result"]["content"][0]["text"])
                self.assertEqual(set(roster_open["flows"].keys()), {"X2"})
                self.assertEqual(roster_open["total_open_positions"], 1)

                roster_x2_resp = client.request(
                    8,
                    "tools/call",
                    {"name": "radartrading_get_roster_ssot", "arguments": {"flow_id": "x2"}},
                )
                roster_x2 = json.loads(roster_x2_resp["result"]["content"][0]["text"])
                self.assertEqual(set(roster_x2["flows"].keys()), {"X2"})
                self.assertIn("sl_drift_30d", roster_x2["flows"]["X2"])

                roster_creep_resp = client.request(
                    81,
                    "tools/call",
                    {"name": "radartrading_get_roster_ssot", "arguments": {"only_creeping_sl": True}},
                )
                self.assertFalse(roster_creep_resp["result"]["isError"])
                roster_creep = json.loads(roster_creep_resp["result"]["content"][0]["text"])
                self.assertEqual(roster_creep["flows"], {})
                self.assertEqual(roster_creep["creeping_sl_flows"], [])

                open_x2_resp = client.request(
                    9,
                    "tools/call",
                    {"name": "radartrading_check_open_positions", "arguments": {"flow_id": "X2"}},
                )
                self.assertFalse(open_x2_resp["result"]["isError"])
                open_x2 = json.loads(open_x2_resp["result"]["content"][0]["text"])
                self.assertTrue(open_x2["has_open_positions"])
                self.assertEqual(open_x2["open_count"], 1)
                self.assertEqual(open_x2["positions"][0]["position_id"], "pos_x2_open_1")

                grad_resp = client.request(
                    10,
                    "tools/call",
                    {
                        "name": "radartrading_evaluate_graduation_gates",
                        "arguments": {
                            "manifest_path": "scratch/run_grad.json",
                            "min_trades": 15,
                            "min_pf": 1.30,
                            "max_dd_r": 6.5,
                        },
                    },
                )
                self.assertFalse(grad_resp["result"]["isError"])
                grad_data = json.loads(grad_resp["result"]["content"][0]["text"])
                self.assertEqual(grad_data["flows"]["X2"]["recommendation"], "PROMOTE_TO_LIVE")

                xray_resp = client.request(
                    11,
                    "tools/call",
                    {
                        "name": "radartrading_inspect_trade_xray",
                        "arguments": {
                            "manifest_path": str(fixtures["xray_manifest"]),
                            "flow_id": "X2",
                            "outcome_filter": "SL",
                            "limit": 2,
                        },
                    },
                )
                self.assertFalse(xray_resp["result"]["isError"])
                xray_data = json.loads(xray_resp["result"]["content"][0]["text"])
                self.assertEqual(xray_data["count"], 2)
                for tr in xray_data["trades"]:
                    en_ts = pd.Timestamp(tr["entry_utc"]).tz_convert("UTC")
                    for tf_block in tr["candles"].values():
                        for bar in tf_block["bars"]:
                            self.assertLessEqual(pd.Timestamp(bar["close_utc"]).tz_convert("UTC"), en_ts)

                blocked_open_resp = client.request(
                    12,
                    "tools/call",
                    {
                        "name": "radartrading_apply_verified_update",
                        "arguments": {
                            "flow_id": "X2",
                            "updates": {"live_mode": True},
                        },
                    },
                )
                self.assertTrue(blocked_open_resp["result"]["isError"])
                blocked_err = json.loads(blocked_open_resp["result"]["content"][0]["text"])
                self.assertEqual(blocked_err["error_type"], "RuntimeError")
                self.assertIn("Open-Position Lock", blocked_err["error"])

                pong_after_block = client.request(13, "ping")
                self.assertEqual(pong_after_block["result"], {})

                unknown_method_resp = client.request(14, "unknown/does_not_exist")
                self.assertEqual(unknown_method_resp["error"]["code"], -32601)

                pong_after_32601 = client.request(15, "ping")
                self.assertEqual(pong_after_32601["result"], {})

                conn = sqlite3.connect(str(x2_db))
                try:
                    conn.execute("DELETE FROM open_positions")
                    conn.commit()
                finally:
                    conn.close()

                blocked_ab_resp = client.request(
                    16,
                    "tools/call",
                    {
                        "name": "radartrading_apply_verified_update",
                        "arguments": {
                            "flow_id": "X2",
                            "updates": {"displacement_mult": 0.68},
                            "baseline_manifest": "scratch/ab_base.json",
                            "candidate_manifest": "scratch/ab_cand_bad.json",
                        },
                    },
                )
                self.assertTrue(blocked_ab_resp["result"]["isError"])
                blocked_ab_err = json.loads(blocked_ab_resp["result"]["content"][0]["text"])
                self.assertEqual(blocked_ab_err["error_type"], "ValueError")
                self.assertIn("Anti-Overfit Gate", blocked_ab_err["error"])

                ok_exp_update = client.request(
                    17,
                    "tools/call",
                    {
                        "name": "radartrading_apply_verified_update",
                        "arguments": {
                            "flow_id": "X2",
                            "updates": {"displacement_mult": 0.68},
                            "baseline_manifest": "scratch/ab_base.json",
                            "candidate_manifest": "scratch/ab_cand_good.json",
                        },
                    },
                )
                self.assertFalse(ok_exp_update["result"]["isError"])
                ok_exp_payload = json.loads(ok_exp_update["result"]["content"][0]["text"])
                self.assertTrue(ok_exp_payload["ok"])
                self.assertAlmostEqual(ok_exp_payload["flow_ssot"]["key_params"]["displacement_mult"], 0.68)
                self.assertTrue((root / "configs" / "flows_seed.json").exists())
                self.assertTrue((root / "data" / "paper_trading.sqlite3").exists())

                ok_core_update = client.request(
                    18,
                    "tools/call",
                    {
                        "name": "radartrading_apply_verified_update",
                        "arguments": {
                            "flow_id": "B1",
                            "updates": {"swing_left": 4},
                            "baseline_manifest": str(fixtures["base_manifest"]),
                            "candidate_manifest": str(fixtures["cand_good_manifest"]),
                        },
                    },
                )
                self.assertFalse(ok_core_update["result"]["isError"])
                ok_core_payload = json.loads(ok_core_update["result"]["content"][0]["text"])
                self.assertEqual(ok_core_payload["flow_ssot"]["key_params"]["swing_left"], 4)

                parity_resp = client.request(
                    19,
                    "tools/call",
                    {
                        "name": "radartrading_run_parity_drift_audit",
                        "arguments": {
                            "manifest_path": "scratch/ab_cand_good.json",
                            "flows": "X2",
                        },
                    },
                )
                self.assertFalse(parity_resp["result"]["isError"])
                parity_payload = json.loads(parity_resp["result"]["content"][0]["text"])
                self.assertEqual(parity_payload["status"], "ALERT")
                self.assertTrue(parity_payload["has_logic_parity_alert"])
                self.assertEqual(parity_payload["summary"]["total_bt_trades"], 2)
                self.assertEqual(parity_payload["summary"]["counts"]["LOGIC_PARITY_ALERT"], 2)
            finally:
                rc, _ = client.close()
            self.assertEqual(rc, 0)

    def test_stdio_protocol_edge_cases_malformed_json_batches_and_stdout_shield(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            env = dict(os.environ)
            env.pop("RADARTRADING_ROOT", None)

            client = _StdioMcpClient(
                [sys.executable, str(MCP_SCRIPT), "--root-dir", str(root)],
                env=env,
                cwd=REPO_ROOT,
            )
            try:
                client.send_raw_line("   ")
                client.send_raw_line("{corrupted-json")
                parse_err = client.read_json()
                self.assertEqual(parse_err["error"]["code"], -32700)

                client.send_json(42)
                inv_req = client.read_json()
                self.assertEqual(inv_req["error"]["code"], -32600)

                client.send_json([])
                empty_batch_err = client.read_json()
                self.assertEqual(empty_batch_err["error"]["code"], -32600)

                client.send_json(
                    [
                        {"jsonrpc": "2.0", "method": "notifications/initialized"},
                        {"jsonrpc": "2.0", "id": "b1", "method": "ping"},
                        {"jsonrpc": "2.0", "id": "b2", "method": "tools/list"},
                    ]
                )
                batch_resp = client.read_json()
                self.assertIsInstance(batch_resp, list)
                self.assertEqual(len(batch_resp), 2)
                self.assertEqual(batch_resp[0]["id"], "b1")
                self.assertEqual(batch_resp[1]["id"], "b2")

                bad_params = client.request(20, "tools/call", {"name": "", "arguments": {}})
                self.assertEqual(bad_params["error"]["code"], -32602)

                bad_args_type = {
                    "jsonrpc": "2.0",
                    "id": 21,
                    "method": "tools/call",
                    "params": {"name": "radartrading_get_roster_ssot", "arguments": ["not", "dict"]},
                }
                client.send_json(bad_args_type)
                bad_args_resp = client.read_json()
                self.assertEqual(bad_args_resp["error"]["code"], -32602)

                unknown_tool = client.request(
                    22,
                    "tools/call",
                    {"name": "radartrading_nonexistent_tool", "arguments": {}},
                )
                self.assertTrue(unknown_tool["result"]["isError"])

                unknown_arg = client.request(
                    23,
                    "tools/call",
                    {"name": "radartrading_get_roster_ssot", "arguments": {"unexpected_flag": 1}},
                )
                self.assertTrue(unknown_arg["result"]["isError"])

                wrong_bool_type = client.request(
                    24,
                    "tools/call",
                    {"name": "radartrading_get_roster_ssot", "arguments": {"only_open": "yes"}},
                )
                self.assertTrue(wrong_bool_type["result"]["isError"])

                missing_manifest = client.request(
                    25,
                    "tools/call",
                    {
                        "name": "radartrading_evaluate_graduation_gates",
                        "arguments": {"manifest_path": "scratch/not_found.json"},
                    },
                )
                self.assertTrue(missing_manifest["result"]["isError"])
                missing_err = json.loads(missing_manifest["result"]["content"][0]["text"])
                self.assertEqual(missing_err["error_type"], "FileNotFoundError")

                alive_check = client.request(26, "ping")
                self.assertEqual(alive_check["result"], {})
            finally:
                rc, _ = client.close()
            self.assertEqual(rc, 0)

        def _noisy_roster(*, root_dir: Path | None = None) -> dict[str, Any]:
            print("STRAY_STDOUT_NOISE_FROM_LIBRARY")
            return {
                "generated_at_utc": "2026-12-16T00:00:00+00:00",
                "live_count": 0,
                "paper_count": 0,
                "total_open_positions": 0,
                "flows": {},
            }

        in_buf = io.StringIO(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 99,
                    "method": "tools/call",
                    "params": {"name": "radartrading_get_roster_ssot", "arguments": {}},
                }
            )
            + "\n"
        )
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        with patch.object(radartrading_mcp, "get_flows_roster_ssot", side_effect=_noisy_roster):
            with patch("sys.stderr", err_buf):
                radartrading_mcp.serve_stdio(in_stream=in_buf, out_stream=out_buf)
        parsed_out = json.loads(out_buf.getvalue().strip())
        self.assertEqual(parsed_out["id"], 99)
        self.assertFalse(parsed_out["result"]["isError"])
        self.assertIn("STRAY_STDOUT_NOISE_FROM_LIBRARY", err_buf.getvalue())

    def test_cli_mode_1_to_1_parity_and_failure_exit_codes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_workspace_fixture(root)
            _insert_open_position(
                root / "data" / "xau_x2_paper_trading.sqlite3",
                position_id="cli_open_x2",
                symbol="XAUUSDc",
                side="sell",
                volume=0.05,
                entry_price=2660.0,
                stop_loss=2672.0,
                take_profit=2640.0,
                origin="auto_x2",
            )

            cli_calls: list[tuple[str, dict[str, Any]]] = [
                ("radartrading_get_roster_ssot", {"flow_id": "X2"}),
                ("radartrading_check_open_positions", {"flow_id": "X2"}),
                ("radartrading_evaluate_graduation_gates", {"manifest_path": "scratch/run_grad.json"}),
                ("radartrading_inspect_trade_xray", {"manifest_path": "scratch/run_xray.json", "flow_id": "X2", "limit": 1}),
                ("radartrading_run_parity_drift_audit", {"manifest_path": "scratch/run_xray.json", "flows": "X2"}),
            ]

            for tool_name, tool_args in cli_calls:
                proc = subprocess.run(
                    [
                        sys.executable,
                        str(MCP_SCRIPT),
                        "--root-dir",
                        str(root),
                        "--cli",
                        tool_name,
                        "--args",
                        json.dumps(tool_args),
                    ],
                    cwd=str(REPO_ROOT),
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    timeout=60,
                )
                self.assertEqual(proc.returncode, 0, msg=proc.stderr or proc.stdout)
                cli_payload = json.loads(proc.stdout)

                rpc_resp = radartrading_mcp.handle_jsonrpc_message(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {"name": tool_name, "arguments": tool_args},
                    },
                    root_dir=root,
                )
                assert rpc_resp is not None
                mcp_payload = json.loads(rpc_resp["result"]["content"][0]["text"])
                if "generated_at_utc" in cli_payload and "generated_at_utc" in mcp_payload:
                    cli_payload.pop("generated_at_utc")
                    mcp_payload.pop("generated_at_utc")
                self.assertEqual(cli_payload, mcp_payload)

            bad_json_proc = subprocess.run(
                [sys.executable, str(MCP_SCRIPT), "--root-dir", str(root), "--cli", "radartrading_get_roster_ssot", "--args", "{bad"],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=30,
            )
            self.assertEqual(bad_json_proc.returncode, 1)
            self.assertFalse(json.loads(bad_json_proc.stdout)["ok"])

            blocked_cli_proc = subprocess.run(
                [
                    sys.executable,
                    str(MCP_SCRIPT),
                    "--root-dir",
                    str(root),
                    "--cli",
                    "radartrading_apply_verified_update",
                    "--args",
                    json.dumps({"flow_id": "X2", "updates": {"live_mode": True}}),
                ],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=30,
            )
            self.assertEqual(blocked_cli_proc.returncode, 1)
            blocked_cli_err = json.loads(blocked_cli_proc.stdout)
            self.assertFalse(blocked_cli_err["ok"])
            self.assertIn("Open-Position Lock", blocked_cli_err["error"])

    def test_workspace_plugin_and_mcp_config_schema_and_launch(self) -> None:
        self.assertTrue(PLUGIN_JSON.exists())
        self.assertTrue(MCP_CONFIG_JSON.exists())

        plugin_data = json.loads(PLUGIN_JSON.read_text(encoding="utf-8"))
        allowed_plugin_keys = {
            "name",
            "description",
            "logo",
            "suggestedPrompts",
            "displayName",
            "version",
            "author",
            "homepage",
            "repository",
            "disabled",
        }
        self.assertTrue(set(plugin_data.keys()).issubset(allowed_plugin_keys))
        self.assertEqual(plugin_data["name"], "radartrading-ops")
        self.assertEqual(plugin_data["displayName"], "RadarTrading Quant & Ops")
        self.assertEqual(plugin_data["version"], "1.0.0")
        self.assertTrue(str(plugin_data["description"]).strip())
        prompts = plugin_data["suggestedPrompts"]
        self.assertIsInstance(prompts, list)
        self.assertEqual(len(prompts), 3)
        self.assertTrue(all(isinstance(p, str) and p.strip() for p in prompts))

        mcp_cfg = json.loads(MCP_CONFIG_JSON.read_text(encoding="utf-8"))
        self.assertEqual(set(mcp_cfg.keys()), {"mcpServers"})
        self.assertIn("radartrading-ops-mcp", mcp_cfg["mcpServers"])

        srv = mcp_cfg["mcpServers"]["radartrading-ops-mcp"]
        allowed_server_keys = {
            "command",
            "args",
            "env",
            "cwd",
            "url",
            "headers",
            "disabled",
            "variables",
        }
        self.assertTrue(set(srv.keys()).issubset(allowed_server_keys))
        self.assertEqual(
            srv["env"],
            {
                "PYTHONIOENCODING": "utf-8",
                "PYTHONUNBUFFERED": "1",
            },
        )

        raw_cmd = str(srv["command"]).replace("${PLUGIN_ROOT}", str(PLUGIN_DIR))
        raw_args = [str(a).replace("${PLUGIN_ROOT}", str(PLUGIN_DIR)) for a in srv["args"]]
        resolved_cwd = (PLUGIN_DIR / srv["cwd"]).resolve() if srv.get("cwd") else PLUGIN_DIR.resolve()

        self.assertEqual(resolved_cwd, REPO_ROOT.resolve())
        resolved_cmd = sys.executable if raw_cmd == "python" else (shutil.which(raw_cmd) or shutil.which(sys.executable))
        self.assertTrue(resolved_cmd, msg=f"Resolved command missing: {raw_cmd}")
        self.assertEqual(Path(raw_args[0]).resolve(), MCP_SCRIPT.resolve())

        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ)
            env.update(srv["env"])
            env["RADARTRADING_ROOT"] = tmp
            client = _StdioMcpClient([resolved_cmd, *raw_args], env=env, cwd=resolved_cwd)
            try:
                init_resp = client.request(1, "initialize", {"protocolVersion": "2025-03-26"})
                self.assertEqual(init_resp["result"]["serverInfo"]["name"], "radartrading-ops-mcp")
                pong = client.request(2, "ping")
                self.assertEqual(pong["result"], {})
            finally:
                rc, _ = client.close()
            self.assertEqual(rc, 0)

    def test_compare_manifests_and_roster_effective_config(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "data").mkdir(parents=True, exist_ok=True)
            (root / "configs").mkdir(parents=True, exist_ok=True)

            roster = radartrading_mcp.execute_mcp_tool(
                "radartrading_get_roster_ssot",
                {"flow_id": "X2"},
                root_dir=root,
            )
            self.assertIn("effective_config", roster)
            self.assertFalse(roster["effective_config"]["degraded"])
            self.assertTrue(roster["effective_config"]["config_hash"])
            self.assertEqual(roster["storage_collisions"], {})

            base_p = root / "base.json"
            cand_p = root / "cand.json"
            t_win = _make_trade(
                flow_id="X2",
                symbol="XAUUSDc",
                side="buy",
                entry_utc="2026-12-01T10:00:00+00:00",
                exit_utc="2026-12-01T11:00:00+00:00",
                entry=2650.0,
                sl=2640.0,
                tp=2665.0,
                outcome="TP",
                r_mult=1.5,
            )
            t_loss = _make_trade(
                flow_id="X2",
                symbol="XAUUSDc",
                side="sell",
                entry_utc="2026-12-02T10:00:00+00:00",
                exit_utc="2026-12-02T11:00:00+00:00",
                entry=2660.0,
                sl=2670.0,
                tp=2645.0,
                outcome="SL",
                r_mult=-1.0,
            )
            base_p.write_text(json.dumps({"trades": [t_win, t_loss]}), encoding="utf-8")
            cand_p.write_text(json.dumps({"trades": [t_win]}), encoding="utf-8")

            cmp_res = radartrading_mcp.execute_mcp_tool(
                "radartrading_compare_manifests",
                {
                    "baseline_manifest": str(base_p),
                    "candidate_manifest": str(cand_p),
                    "flows": "X2",
                },
                root_dir=root,
            )
            self.assertTrue(cmp_res["net_r_improved"])
            self.assertTrue(cmp_res["rejected_expectancy_negative"])
            self.assertEqual(cmp_res["baseline"]["n"], 2)
            self.assertEqual(cmp_res["candidate"]["n"], 1)

            with self.assertRaises(ValueError):
                radartrading_mcp.execute_mcp_tool(
                    "radartrading_compare_manifests",
                    {
                        "baseline_manifest": str(base_p),
                        "candidate_manifest": str(cand_p),
                        "unknown_param": 1,
                    },
                    root_dir=root,
                )

    def test_run_backtest_tool_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts_dir = root / "scripts"
            scripts_dir.mkdir(parents=True, exist_ok=True)
            bt_script = scripts_dir / "backtest_live_parity.py"
            bt_script.write_text("print('stub')\n", encoding="utf-8")
            out_dir = root / "bt_out"

            def _fake_run(cmd, **kwargs):
                out_dir.mkdir(parents=True, exist_ok=True)
                manifest = {
                    "run_id": "run_20261220T000000Z_abc12345",
                    "generated_at_utc": "2026-12-20T00:00:00+00:00",
                    "start_utc": "2026-12-16T00:00:00+00:00",
                    "config_sha256": "abc12345",
                    "effective_config": {"config_hash": "eff123", "degraded": False},
                    "execution_source_split": {"tick_exact": {"n": 1}, "ohlc_fallback": {"n": 0}},
                    "portfolio_replay": {"net_r": 1.5},
                    "trades": [{"flow_id": "X2", "outcome": "TP"}],
                }
                (out_dir / "run_20261220T000000Z_abc12345.json").write_text(
                    json.dumps(manifest), encoding="utf-8"
                )
                return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

            with patch.object(radartrading_mcp.subprocess, "run", side_effect=_fake_run) as mocked:
                res = radartrading_mcp.execute_mcp_tool(
                    "radartrading_run_backtest",
                    {
                        "flows": "X2,X3",
                        "days": 3.5,
                        "full": True,
                        "manifest_dir": str(out_dir),
                        "timeout_sec": 60,
                    },
                    root_dir=root,
                )
            self.assertTrue(res["ok"])
            self.assertEqual(res["run_id"], "run_20261220T000000Z_abc12345")
            self.assertEqual(res["trade_count"], 1)
            called_cmd = mocked.call_args[0][0]
            self.assertIn("--flows", called_cmd)
            self.assertIn("X2,X3", called_cmd)
            self.assertIn("--days", called_cmd)
            self.assertIn("--full", called_cmd)

            def _fail_run(cmd, **kwargs):
                return subprocess.CompletedProcess(cmd, 2, stdout="", stderr="boom")

            with patch.object(radartrading_mcp.subprocess, "run", side_effect=_fail_run):
                with self.assertRaises(RuntimeError):
                    radartrading_mcp.execute_mcp_tool(
                        "radartrading_run_backtest",
                        {"manifest_dir": str(out_dir)},
                        root_dir=root,
                    )

            with self.assertRaises(ValueError):
                radartrading_mcp.execute_mcp_tool(
                    "radartrading_run_backtest",
                    {"days": 0},
                    root_dir=root,
                )

    def test_apply_verified_update_supports_new_strategy_keys(self) -> None:
        from tools.radartrading_ops.safe_patch import EXPERIMENTAL_API_KEYS, _validate_and_draft_experimental_config
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS

        for key in (
            "bb_period",
            "bb_std",
            "counter_htf_min_macro_stretch_atr",
            "d1_trend_align_adx",
            "max_macro_adx",
            "max_setup_adx",
            "min_setup_e21_stretch_atr",
        ):
            self.assertIn(key, EXPERIMENTAL_API_KEYS)

        base_cfg = DEFAULT_EXPERIMENTAL_FLOWS[0]
        draft = _validate_and_draft_experimental_config(
            base_cfg,
            {
                "bb_period": 24,
                "bb_std": 2.25,
                "max_macro_adx": 32.0,
                "min_setup_e21_stretch_atr": 1.5,
            },
        )
        self.assertEqual(draft.bb_period, 24)
        self.assertEqual(draft.bb_std, 2.25)
        self.assertEqual(draft.max_macro_adx, 32.0)
        self.assertEqual(draft.min_setup_e21_stretch_atr, 1.5)

        cleared = _validate_and_draft_experimental_config(draft, {"clear_max_macro_adx": True})
        self.assertIsNone(cleared.max_macro_adx)

    def test_run_backtest_reuses_cached_manifest_when_matching_hash_and_flows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "scripts").mkdir(parents=True, exist_ok=True)
            (root / "scripts" / "backtest_live_parity.py").write_text("x = 1\n", encoding="utf-8")
            bt_dir = root / "data" / "backtest_runs"
            bt_dir.mkdir(parents=True, exist_ok=True)
            manifest = {
                "run_id": "run_cached_001",
                "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                "start_utc": "2026-12-20T00:00:00+00:00",
                "config_sha256": "sha_1",
                "effective_config": {"config_hash": "eff_hash_match"},
                "cli_args": "scripts/backtest_live_parity.py --flows X5",
                "trades": [{"flow_id": "X5", "outcome": "TP"}],
            }
            (bt_dir / "run_20261225T000000Z_cached.json").write_text(json.dumps(manifest), encoding="utf-8")

            with patch.object(
                radartrading_mcp,
                "get_flows_roster_ssot",
                return_value={"effective_config": {"config_hash": "eff_hash_match"}},
            ), patch.object(radartrading_mcp.subprocess, "run") as mock_sub:
                res = radartrading_mcp.execute_mcp_tool(
                    "radartrading_run_backtest",
                    {"flows": "X5", "reuse_cached_manifest": True, "max_cache_age_hours": 24.0},
                    root_dir=root,
                )
            self.assertTrue(res["ok"])
            self.assertTrue(res["cached"])
            self.assertEqual(res["run_id"], "run_cached_001")
            mock_sub.assert_not_called()

    def test_boss_mcp_tools_audit_pit_payload_and_replay_harness(self) -> None:
        from tools import boss_review_harness
        from tools.radartrading_ops.boss_ops import run_boss_replay_harness

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            ohlcv_dir = data_dir / "ohlcv"
            prompts_dir = root / "prompts"
            prompts_dir.mkdir(parents=True, exist_ok=True)
            (prompts_dir / "AI_Signal_Review.md").write_text("# Boss Prompt", encoding="utf-8")

            ohlcv_store = ParquetOHLCVStore(str(ohlcv_dir))
            for sym, base_px in (("XAUUSDc", 2500.0), ("EURUSDc", 1.08), ("GBPUSDc", 1.27)):
                for tf, freq, cnt in (
                    ("4h", "4h", 60),
                    ("1h", "1h", 90),
                    ("15min", "15min", 120),
                    ("5min", "5min", 220),
                ):
                    times = pd.date_range("2026-12-15T00:00:00Z", periods=cnt, freq=freq, tz="UTC")
                    rows = []
                    for i, ts in enumerate(times):
                        o = base_px + (i % 6) * (0.8 if base_px > 100 else 0.001)
                        step = 1.5 if base_px > 100 else 0.002
                        rows.append(
                            {
                                "datetime": ts,
                                "open": o,
                                "high": o + step,
                                "low": o - step,
                                "close": o + (step * 0.4 if i % 2 == 0 else -step * 0.3),
                                "tick_volume": 120 + (i * 5),
                            }
                        )
                    ohlcv_store.save_frame(tf, sym, pd.DataFrame(rows))

            rev_record = {
                "reviewed_at": datetime.now(timezone.utc).isoformat(),
                "status": "ok",
                "signal_id": "X5:pos-loss-1",
                "flow_id": "X5",
                "mode": "paper",
                "symbol": "XAUUSDc",
                "watch_plan": {"expected_side": "long", "ideal_entry_zone": [2498.0, 2500.0]},
                "review": {
                    "signal_id": "X5:pos-loss-1",
                    "archetype": "TREND_PULLBACK",
                    "decision": "WAIT_SETUP",
                    "total_score": 68,
                    "scores": {
                        "structure": {"subtotal": 22},
                        "location": {"subtotal": 14},
                        "momentum": {"subtotal": 10},
                        "psychology": {"subtotal": 12, "positioning": 4},
                        "risk": {"subtotal": 10},
                    },
                    "missing_data": ["positioning"],
                    "strongest_reason_against": "Chờ hồi về OB",
                },
            }
            data_dir.mkdir(parents=True, exist_ok=True)
            (data_dir / "boss_reviews.jsonl").write_text(json.dumps(rev_record) + "\n", encoding="utf-8")

            audit_res = radartrading_mcp.execute_mcp_tool(
                "radartrading_boss_audit",
                {"days": 30},
                root_dir=root,
            )
            self.assertTrue(audit_res["ok"])
            self.assertEqual(audit_res["review_telemetry"]["valid_reviews"], 1)
            self.assertEqual(audit_res["review_telemetry"]["watch_plan_count"], 1)
            self.assertEqual(audit_res["review_telemetry"]["subscore_averages"]["positioning"], 4.0)

            with self.assertRaises(ValueError):
                radartrading_mcp.execute_mcp_tool("radartrading_boss_pit_payload", {}, root_dir=root)

            pit_res = radartrading_mcp.execute_mcp_tool(
                "radartrading_boss_pit_payload",
                {
                    "symbol": "XAUUSDc",
                    "as_of": "2026-12-16T10:17:00Z",
                    "include_candles": False,
                },
                root_dir=root,
            )
            self.assertTrue(pit_res["ok"])
            self.assertEqual(pit_res["payload"]["timeframes"]["ltf"]["candles"], [])
            self.assertGreater(pit_res["payload"]["timeframes"]["ltf"]["candle_count"], 10)
            self.assertTrue(pit_res["context_completeness"]["has_micro_tf"])

            manifest_p = _write_manifest(
                data_dir / "backtest_runs" / "run_boss_test.json",
                [
                    _make_trade(
                        flow_id="X5",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc="2026-12-16T08:15:00+00:00",
                        exit_utc="2026-12-16T10:00:00+00:00",
                        entry=2501.0,
                        sl=2497.0,
                        tp=2509.0,
                        outcome="TP",
                        r_mult=2.0,
                    )
                ],
            )
            rep_mcp = radartrading_mcp.execute_mcp_tool(
                "radartrading_boss_replay",
                {"source": "manifest", "manifest_path": str(manifest_p), "limit": 5},
                root_dir=root,
            )
            self.assertTrue(rep_mcp["ok"])
            self.assertEqual(rep_mcp["evaluated_count"], 1)
            self.assertEqual(rep_mcp["valid_payload_count"], 1)

            sim_rep = run_boss_replay_harness(
                root_dir=root,
                source="manifest",
                manifest_path=manifest_p,
                limit=1,
                horizon_hours=4.0,
                runner=lambda p, **_kw: {
                    "signal_id": p["signal_id"],
                    "archetype": "TREND_PULLBACK",
                    "decision": "ENTER_NOW",
                    "total_score": 84,
                    "setup": {
                        "side": "long",
                        "entry": float(p["current_price"]["ask"]),
                        "stop_loss": float(p["current_price"]["ask"]) - 1.0,
                        "take_profit": float(p["current_price"]["ask"]) + 1.5,
                        "net_rr": 1.5,
                    },
                },
            )
            self.assertEqual(sim_rep["summary"]["simulated_enter_count"], 1)
            self.assertIsNotNone(sim_rep["items"][0]["forward_simulation"])

            exit_code = boss_review_harness.main(["--root-dir", str(root), "audit", "--days", "7", "--format", "md"])
            self.assertEqual(exit_code, 0)


if __name__ == "__main__":
    unittest.main()
