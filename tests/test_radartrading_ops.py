from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch
from typing import Any

import numpy as np
import pandas as pd

from app.experimental_flows import TIMEFRAMES
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from tools.radartrading_ops import (
    apply_verified_flow_update,
    check_open_positions_for_flow,
    compare_manifests_programmatic,
    evaluate_graduation_gates,
    get_flows_roster_ssot,
    inspect_trade_xray,
)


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


def _insert_closed_trade(
    db_path: Path,
    *,
    position_id: str,
    symbol: str,
    side: str,
    realized_pnl: float,
    closed_at_msc: int,
    origin: str | None = None,
) -> None:
    store = PaperStore(db_path)
    store.initialize(initial_balance=Decimal("4000"), leverage=500)
    conn = sqlite3.connect(str(db_path))
    try:
        reason = "take_profit" if realized_pnl >= 0 else "stop_loss"
        conn.execute(
            "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
            "opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) "
            "VALUES (?, ?, ?, '0.10', '2650.0', '2640.0', '2665.0', ?, '10.0', '2665.0', ?, ?, ?)",
            (
                position_id,
                symbol,
                side,
                closed_at_msc - 600_000,
                closed_at_msc,
                reason,
                str(realized_pnl),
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


def _make_manifest_trade(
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
    note: str = "order_block",
    lifecycle_note: str = "",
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
        "note": note,
        "lifecycle_note": lifecycle_note,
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


class RadarTradingOpsTests(unittest.TestCase):
    def test_roster_ssot_24_flows_and_3_tier_override_precedence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            roster_default = get_flows_roster_ssot(root_dir=root)
            self.assertEqual(len(roster_default["flows"]), 34)
            self.assertEqual(roster_default["live_count"] + roster_default["paper_count"], 34)
            self.assertEqual(roster_default["total_open_positions"], 0)

            expected_ids = {
                "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12",
                "X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11",
                "J1", "G1", "G2", "G4", "E1", "E2", "E3", "T1", "O1", "O2", "O3",
            }
            self.assertEqual(set(roster_default["flows"].keys()), expected_ids)
            for f_entry in roster_default["flows"].values():
                self.assertTrue(all(v == "code_default" for v in f_entry["config_sources"].values()))

            cfg_dir = root / "configs"
            cfg_dir.mkdir(parents=True, exist_ok=True)
            (cfg_dir / "flows_seed.json").write_text(
                json.dumps(
                    {
                        "X2": {
                            "displacement_mult": 0.68,
                            "live_mode": True,
                        },
                        "X3": {
                            "primary_rr": 1.55,
                        },
                    }
                ),
                encoding="utf-8",
            )

            roster_json = get_flows_roster_ssot(root_dir=root)
            x2_json = roster_json["flows"]["X2"]
            self.assertAlmostEqual(x2_json["key_params"]["displacement_mult"], 0.68)
            self.assertEqual(x2_json["requested_mode"], "LIVE")
            self.assertEqual(x2_json["config_sources"]["displacement_mult"], "json_seed")
            self.assertEqual(x2_json["config_sources"]["requested_mode"], "json_seed")
            self.assertEqual(x2_json["config_sources"]["swing_left"], "code_default")

            main_db = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(main_db)
            store.initialize(initial_balance=Decimal("4000"), leverage=500)
            store.save_experimental_flow_config(
                "X2",
                {
                    "displacement_mult": 0.77,
                    "live_mode": False,
                    "htf_bias_tf": "4h",
                },
            )

            b1_state = store.get_auto_state("BTCUSDc")
            b1_updated = replace(
                b1_state,
                enabled=True,
                baseline_date="2026-12-16",
                baseline_equity=Decimal("4000"),
                trigger_tf="5min",
                setup_tf="1h",
                macro_tf="4h",
                displacement_mult=0.92,
                buffer_atr_mult=0.95,
                swing_left=4,
                primary_rr=1.80,
                l1_live_mode=False,
            )
            store.save_auto_state(b1_updated, symbol="BTCUSDc")

            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            _insert_closed_trade(
                root / "data" / "xau_x2_paper_trading.sqlite3",
                position_id="p_x2_win",
                symbol="XAUUSDc",
                side="buy",
                realized_pnl=120.0,
                closed_at_msc=now_msc - 1000,
                origin="auto_x2",
            )

            roster_sqlite = get_flows_roster_ssot(root_dir=root)
            x2_sql = roster_sqlite["flows"]["X2"]
            self.assertAlmostEqual(x2_sql["key_params"]["displacement_mult"], 0.77)
            self.assertEqual(x2_sql["requested_mode"], "PAPER")
            self.assertEqual(x2_sql["timeframes"]["htf_bias_tf"], "4h")
            self.assertEqual(x2_sql["config_sources"]["displacement_mult"], "sqlite_override")
            self.assertEqual(x2_sql["config_sources"]["requested_mode"], "sqlite_override")
            self.assertEqual(x2_sql["config_sources"]["htf_bias_tf"], "sqlite_override")
            self.assertEqual(x2_sql["today_closed_count"], 1)
            self.assertAlmostEqual(x2_sql["today_realized_r_est"], 1.5, places=2)

            x3_sql = roster_sqlite["flows"]["X3"]
            self.assertAlmostEqual(x3_sql["key_params"]["primary_rr"], 1.55)
            self.assertEqual(x3_sql["config_sources"]["primary_rr"], "json_seed")

            b1_sql = roster_sqlite["flows"]["B1"]
            self.assertEqual(b1_sql["engine"], "core_slot_1")
            self.assertEqual(b1_sql["requested_mode"], "PAPER")
            self.assertEqual(b1_sql["key_params"]["swing_left"], 4)
            self.assertAlmostEqual(b1_sql["key_params"]["displacement_mult"], 0.92)
            self.assertAlmostEqual(b1_sql["key_params"]["primary_rr"], 1.80)
            self.assertEqual(b1_sql["config_sources"]["swing_left"], "sqlite_override")
            self.assertEqual(b1_sql["config_sources"]["displacement_mult"], "sqlite_override")
            self.assertEqual(b1_sql["config_sources"]["primary_rr"], "sqlite_override")
            self.assertEqual(b1_sql["config_sources"]["requested_mode"], "sqlite_override")
            self.assertEqual(b1_sql["config_sources"]["buffer_atr_mult"], "code_default")

    def test_radartrading_root_env_var_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _insert_open_position(
                root / "data" / "xau_x4_paper_trading.sqlite3",
                position_id="env_iso_1",
                symbol="XAUUSDc",
                side="buy",
                volume=0.04,
                entry_price=2650.0,
                stop_loss=2638.0,
                take_profit=2670.0,
            )
            with patch.dict(os.environ, {"RADARTRADING_ROOT": str(root)}, clear=False):
                pos = check_open_positions_for_flow("X4")
                self.assertEqual(len(pos), 1)
                self.assertEqual(pos[0]["position_id"], "env_iso_1")
                roster = get_flows_roster_ssot()
                self.assertEqual(roster["total_open_positions"], 1)

    def test_check_open_positions_shared_and_isolated_with_symbol_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            main_db = root / "data" / "paper_trading.sqlite3"
            x2_iso_db = root / "data" / "xau_x2_paper_trading.sqlite3"
            b1_iso_db = root / "data" / "btc_b1_paper_trading.sqlite3"

            _insert_open_position(
                main_db,
                position_id="live_x2_1",
                symbol="XAUUSDc",
                side="buy",
                volume=0.05,
                entry_price=2650.0,
                stop_loss=2638.0,
                take_profit=2668.0,
                origin="auto_x2",
            )
            _insert_open_position(
                x2_iso_db,
                position_id="paper_x2_2",
                symbol="XAUUSDc",
                side="sell",
                volume=0.08,
                entry_price=2660.0,
                stop_loss=2672.0,
                take_profit=2643.0,
                origin="auto_x2",
            )
            _insert_open_position(
                x2_iso_db,
                position_id="manual_ignored",
                symbol="XAUUSDc",
                side="buy",
                volume=0.01,
                entry_price=2650.0,
                stop_loss=2640.0,
                take_profit=2670.0,
                origin="manual",
            )
            _insert_open_position(
                main_db,
                position_id="live_btc_smc",
                symbol="BTCUSDc",
                side="buy",
                volume=0.10,
                entry_price=95000.0,
                stop_loss=94500.0,
                take_profit=95800.0,
                origin="auto_smc",
            )
            _insert_open_position(
                b1_iso_db,
                position_id="paper_b1_iso",
                symbol="BTCUSDc",
                side="sell",
                volume=0.10,
                entry_price=96000.0,
                stop_loss=96500.0,
                take_profit=95200.0,
            )

            x2_pos = check_open_positions_for_flow("X2", root_dir=root)
            self.assertEqual({p["position_id"] for p in x2_pos}, {"live_x2_1", "paper_x2_2"})
            self.assertEqual(
                {p["db_file"] for p in x2_pos},
                {"data/paper_trading.sqlite3", "data/xau_x2_paper_trading.sqlite3"},
            )

            b1_pos = check_open_positions_for_flow("B1", root_dir=root)
            self.assertEqual({p["position_id"] for p in b1_pos}, {"live_btc_smc", "paper_b1_iso"})

            x1_pos = check_open_positions_for_flow("X1", root_dir=root)
            self.assertEqual(x1_pos, [])

            roster = get_flows_roster_ssot(root_dir=root)
            self.assertEqual(roster["total_open_positions"], 4)

            with self.assertRaises(ValueError):
                check_open_positions_for_flow("UNKNOWN_FLOW", root_dir=root)

    def test_check_open_positions_supports_paper_positions_alias_tables(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            main_db = root / "data" / "paper_trading.sqlite3"
            main_db.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(main_db))
            try:
                conn.execute(
                    "CREATE TABLE paper_positions (position_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, "
                    "volume REAL, entry_price REAL, stop_loss REAL, take_profit REAL)"
                )
                conn.execute(
                    "CREATE TABLE paper_position_origins (position_id TEXT PRIMARY KEY, origin TEXT)"
                )
                conn.execute(
                    "INSERT INTO paper_positions VALUES ('alias_pos_1', 'XAUUSDc', 'buy', 0.05, 2650.0, 2635.0, 2675.0)"
                )
                conn.execute(
                    "INSERT INTO paper_position_origins VALUES ('alias_pos_1', 'auto_x5')"
                )
                conn.commit()
            finally:
                conn.close()

            x5_pos = check_open_positions_for_flow("X5", root_dir=root)
            self.assertEqual(len(x5_pos), 1)
            self.assertEqual(x5_pos[0]["position_id"], "alias_pos_1")
            self.assertEqual(x5_pos[0]["origin"], "auto_x5")

    def test_evaluate_graduation_gates_four_recommendations_and_tick_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base_dt = datetime(2026, 11, 1, 8, 0, tzinfo=timezone.utc)
            trades: list[dict[str, Any]] = []

            for i in range(16):
                dt_in = (base_dt + timedelta(days=i)).isoformat()
                dt_out = (base_dt + timedelta(days=i, hours=2)).isoformat()
                is_win = (i % 4) != 0
                trades.append(
                    _make_manifest_trade(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc=dt_in,
                        exit_utc=dt_out,
                        entry=2650.0,
                        sl=2640.0,
                        tp=2664.0,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.4 if is_win else -1.0,
                        tick_exact=(i >= 8),
                    )
                )
                trades.append(
                    _make_manifest_trade(
                        flow_id="B1",
                        symbol="BTCUSDc",
                        side="buy",
                        entry_utc=dt_in,
                        exit_utc=dt_out,
                        entry=90000.0,
                        sl=89500.0,
                        tp=90800.0,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.6 if is_win else -1.0,
                        tick_exact=True,
                    )
                )

            for i in range(16):
                dt_in = (base_dt + timedelta(days=i)).isoformat()
                dt_out = (base_dt + timedelta(days=i, hours=2)).isoformat()
                is_tick = i >= 13
                is_win = not is_tick
                trades.append(
                    _make_manifest_trade(
                        flow_id="X4",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc=dt_in,
                        exit_utc=dt_out,
                        entry=2650.0,
                        sl=2640.0,
                        tp=2665.0,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.5 if is_win else -1.0,
                        tick_exact=is_tick,
                    )
                )

            for i in range(16):
                dt_in = (base_dt + timedelta(days=i)).isoformat()
                dt_out = (base_dt + timedelta(days=i, hours=2)).isoformat()
                is_tick = i >= 12
                is_win = not is_tick
                trades.append(
                    _make_manifest_trade(
                        flow_id="X5",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc=dt_in,
                        exit_utc=dt_out,
                        entry=2650.0,
                        sl=2640.0,
                        tp=2665.0,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.5 if is_win else -1.0,
                        tick_exact=is_tick,
                    )
                )

            for i in range(12):
                dt_in = (base_dt + timedelta(days=i)).isoformat()
                dt_out = (base_dt + timedelta(days=i, hours=1)).isoformat()
                is_win = i < 3
                trades.append(
                    _make_manifest_trade(
                        flow_id="X1",
                        symbol="XAUUSDc",
                        side="sell",
                        entry_utc=dt_in,
                        exit_utc=dt_out,
                        entry=2650.0,
                        sl=2662.0,
                        tp=2632.0,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.5 if is_win else -1.0,
                        tick_exact=True,
                    )
                )

            trades.append(
                _make_manifest_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(days=20)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=20, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2665.0,
                    outcome="OPEN",
                    r_mult=0.0,
                )
            )

            manifest_p = _write_manifest(root / "scratch" / "run_grad.json", trades)
            res = evaluate_graduation_gates(manifest_p, root_dir=root)

            self.assertEqual(len(res["flows"]), 34)
            self.assertEqual(res["flows"]["X2"]["n"], 16)
            self.assertEqual(res["flows"]["X2"]["recommendation"], "PROMOTE_TO_LIVE")
            self.assertAlmostEqual(
                res["flows"]["X2"]["h1_net_r"] + res["flows"]["X2"]["h2_net_r"],
                res["flows"]["X2"]["net_r"],
                places=2,
            )
            self.assertEqual(res["flows"]["B1"]["recommendation"], "KEEP_LIVE")
            self.assertEqual(res["flows"]["X1"]["recommendation"], "DEMOTE_TO_PAPER")
            self.assertEqual(res["flows"]["X3"]["recommendation"], "KEEP_PAPER")
            self.assertGreater(res["flows"]["X4"]["net_r"], 0.0)
            self.assertLess(res["flows"]["X4"]["tick_net_r"], 0.0)
            self.assertEqual(res["flows"]["X4"]["recommendation"], "KEEP_PAPER")
            self.assertGreater(res["flows"]["X5"]["net_r"], 0.0)
            self.assertEqual(res["flows"]["X5"]["tick_n"], 4)
            self.assertLess(res["flows"]["X5"]["tick_net_r"], -0.5)
            self.assertEqual(res["flows"]["X5"]["recommendation"], "DEMOTE_TO_PAPER")

            with self.assertRaises(FileNotFoundError):
                evaluate_graduation_gates(root / "scratch" / "missing.json", root_dir=root)

    def test_inspect_trade_xray_zero_lookahead_ticks_and_symmetry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ohlcv_dir = root / "data" / "parquet_ohlcv"
            store = ParquetOHLCVStore(str(ohlcv_dir))

            start_bar = pd.Timestamp("2026-11-10T00:00:00+00:00")
            rows_5m: list[dict[str, Any]] = []
            px = 2600.0
            for idx in range(360):
                ts = start_bar + pd.Timedelta(minutes=5 * idx)
                wave = float(8.0 * np.sin(idx / 6.0))
                open_p = px + wave
                close_p = px + 8.0 * float(np.sin((idx + 1) / 6.0))
                high_p = max(open_p, close_p) + 2.5
                low_p = min(open_p, close_p) - 2.5
                rows_5m.append(
                    {
                        "datetime": ts,
                        "open": round(open_p, 2),
                        "high": round(high_p, 2),
                        "low": round(low_p, 2),
                        "close": round(close_p, 2),
                        "volume": 100.0,
                    }
                )
            df_5m = pd.DataFrame(rows_5m)
            store.save_frame("5min", "XAUUSDc", df_5m)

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
            tick_df = pd.DataFrame(
                [
                    {"time_msc": en_b_ms + 1000, "bid": 2604.0, "ask": 2604.3},
                    {"time_msc": ex_b_ms - 1000, "bid": 2590.0, "ask": 2590.3},
                    {"time_msc": ex_b_ms + 60_000, "bid": 2588.0, "ask": 2588.3},
                    {"time_msc": ex_b_ms + 300_000, "bid": 2615.0, "ask": 2615.3},
                    {"time_msc": en_s_ms + 1000, "bid": 2595.7, "ask": 2596.0},
                    {"time_msc": ex_s_ms - 1000, "bid": 2616.7, "ask": 2617.0},
                    {"time_msc": ex_s_ms + 60_000, "bid": 2618.7, "ask": 2619.0},
                ]
            )
            tick_df.to_parquet(ticks_dir / "20261110.parquet", index=False)

            manifest_p = _write_manifest(
                root / "scratch" / "run_xray.json",
                [
                    _make_manifest_trade(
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
                    _make_manifest_trade(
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

            xray = inspect_trade_xray(manifest_p, flow_id="X2", outcome_filter="SL", limit=5, root_dir=root)
            self.assertEqual(xray["count"], 2)

            expected_limits = {
                "trigger_tf": 12,
                "setup_tf": 8,
                "macro_tf": 6,
                "htf_bias_tf": 6,
            }

            for item in xray["trades"]:
                entry_ts = pd.Timestamp(item["entry_utc"]).tz_convert("UTC")
                self.assertIn("htf_bias_tf", item["candles"])
                for role, max_cnt in expected_limits.items():
                    tf_block = item["candles"][role]
                    tf_name = tf_block["timeframe"]
                    tf_delta = TIMEFRAMES[tf_name]
                    bars = tf_block["bars"]
                    self.assertGreater(len(bars), 0)
                    self.assertLessEqual(len(bars), max_cnt)
                    for bar in bars:
                        bar_open = pd.Timestamp(bar["open_utc"]).tz_convert("UTC")
                        bar_close = pd.Timestamp(bar["close_utc"]).tz_convert("UTC")
                        self.assertLessEqual(bar_open + tf_delta, entry_ts)
                        self.assertLessEqual(bar_close, entry_ts)

                self.assertIsNotNone(item["ema21_distance_atr"]["setup_tf"])
                self.assertIsNotNone(item["ema21_distance_atr"]["macro_tf"])
                self.assertGreaterEqual(item["mae_r"], 1.0)
                expected_opp = "sell" if item["side"] == "buy" else "buy"
                for ob in item["opposing_order_blocks"]:
                    self.assertEqual(ob["side"], expected_opp)
                    self.assertGreaterEqual(ob["distance_r"], 0.0)

            buy_item = xray["trades"][0]
            sell_item = xray["trades"][1]
            self.assertEqual(buy_item["sl_pathology"], "STOP_HUNT_INDUCEMENT")
            self.assertTrue(buy_item["post_sl_1r_12h"])
            self.assertEqual(sell_item["sl_pathology"], "GIVEBACK_OPPOSING_BARRIER")
            self.assertGreaterEqual(sell_item["mfe_r"], 0.65)

            empty_p = _write_manifest(root / "scratch" / "empty.json", [])
            empty_xray = inspect_trade_xray(empty_p, root_dir=root)
            self.assertEqual(empty_xray["count"], 0)
            self.assertEqual(empty_xray["trades"], [])

            with self.assertRaises(ValueError):
                inspect_trade_xray(manifest_p, limit=0, root_dir=root)

    def test_apply_verified_flow_update_locks_gates_and_atomic_sync(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            x2_iso_db = root / "data" / "xau_x2_paper_trading.sqlite3"
            _insert_open_position(
                x2_iso_db,
                position_id="open_x2_lock",
                symbol="XAUUSDc",
                side="buy",
                volume=0.05,
                entry_price=2650.0,
                stop_loss=2638.0,
                take_profit=2668.0,
                origin="auto_x2",
            )

            with self.assertRaises(RuntimeError):
                apply_verified_flow_update("X2", {"live_mode": True}, root_dir=root)
            self.assertFalse((root / "data" / "paper_trading.sqlite3").exists())
            self.assertFalse((root / "configs" / "flows_seed.json").exists())

            with self.assertRaises(RuntimeError):
                apply_verified_flow_update(
                    "X2",
                    {"trigger_tf": "3min"},
                    require_ab_pass=False,
                    root_dir=root,
                )
            self.assertFalse((root / "data" / "paper_trading.sqlite3").exists())

            conn = sqlite3.connect(str(x2_iso_db))
            try:
                conn.execute("DELETE FROM open_positions")
                conn.commit()
            finally:
                conn.close()

            with self.assertRaises(ValueError):
                apply_verified_flow_update("X2", {"displacement_mult": 0.65}, root_dir=root)
            with self.assertRaises(ValueError):
                apply_verified_flow_update("X2", {"htf_bias_tf": "4h"}, root_dir=root)

            base_dt = datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc)
            base_trades = [
                _make_manifest_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(days=1)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=1, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2664.0,
                    outcome="TP",
                    r_mult=1.4,
                ),
                _make_manifest_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="sell",
                    entry_utc=(base_dt + timedelta(days=3)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=3, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2660.0,
                    tp=2636.0,
                    outcome="SL",
                    r_mult=-1.0,
                ),
                _make_manifest_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(days=8)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=8, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2664.0,
                    outcome="TP",
                    r_mult=1.4,
                ),
                _make_manifest_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="sell",
                    entry_utc=(base_dt + timedelta(days=10)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=10, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2660.0,
                    tp=2636.0,
                    outcome="SL",
                    r_mult=-1.0,
                ),
            ]
            baseline_p = _write_manifest(root / "scratch" / "base.json", base_trades)

            cand_bad_rej_trades = [
                base_trades[1],
                base_trades[2],
                _make_manifest_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(days=12)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=12, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2675.0,
                    outcome="TP",
                    r_mult=2.5,
                ),
            ]
            cand_bad_rej_p = _write_manifest(root / "scratch" / "cand_bad_rej.json", cand_bad_rej_trades)
            ab_bad_rej = compare_manifests_programmatic(baseline_p, cand_bad_rej_p, flows={"X2"})
            self.assertFalse(ab_bad_rej["rejected_expectancy_negative"])
            self.assertFalse(ab_bad_rej["all_gates_passed"])

            with self.assertRaises(ValueError):
                apply_verified_flow_update(
                    "X2",
                    {"displacement_mult": 0.68},
                    baseline_manifest=baseline_p,
                    candidate_manifest=cand_bad_rej_p,
                    root_dir=root,
                )
            self.assertFalse((root / "configs" / "flows_seed.json").exists())

            cand_bad_dd_trades = [
                base_trades[0],
                base_trades[1],
                _make_manifest_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="sell",
                    entry_utc=(base_dt + timedelta(days=4)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=4, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2660.0,
                    tp=2636.0,
                    outcome="SL",
                    r_mult=-1.0,
                ),
                _make_manifest_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="sell",
                    entry_utc=(base_dt + timedelta(days=5)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=5, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2660.0,
                    tp=2636.0,
                    outcome="SL",
                    r_mult=-1.0,
                ),
                base_trades[2],
                _make_manifest_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(days=11)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=11, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2680.0,
                    outcome="TP",
                    r_mult=3.0,
                ),
            ]
            cand_bad_dd_p = _write_manifest(root / "scratch" / "cand_bad_dd.json", cand_bad_dd_trades)
            with self.assertRaises(ValueError):
                apply_verified_flow_update(
                    "X2",
                    {"htf_bias_tf": "4h"},
                    baseline_manifest=baseline_p,
                    candidate_manifest=cand_bad_dd_p,
                    root_dir=root,
                )

            cand_good_trades = [base_trades[0], base_trades[2]]
            cand_good_p = _write_manifest(root / "scratch" / "cand_good.json", cand_good_trades)
            ab_good = compare_manifests_programmatic(baseline_p, cand_good_p, flows={"X2"})
            self.assertTrue(ab_good["all_gates_passed"])
            self.assertEqual(ab_good["removed"]["saved_sl"], 2)
            self.assertEqual(ab_good["removed"]["clipped_win"], 0)
            self.assertLess(ab_good["removed"]["expectancy_r"], 0.0)

            with self.assertRaises(ValueError):
                apply_verified_flow_update(
                    "X2",
                    {"sl_min_dist": 30.0, "sl_max_dist": 20.0},
                    baseline_manifest=baseline_p,
                    candidate_manifest=cand_good_p,
                    root_dir=root,
                )
            with self.assertRaises(ValueError):
                apply_verified_flow_update(
                    "X2",
                    {"trigger_tf": "1h", "setup_tf": "15min"},
                    baseline_manifest=baseline_p,
                    candidate_manifest=cand_good_p,
                    root_dir=root,
                )

            res_x2 = apply_verified_flow_update(
                "X2",
                {"displacement_mult": 0.68, "htf_bias_tf": "4h"},
                baseline_manifest=baseline_p,
                candidate_manifest=cand_good_p,
                root_dir=root,
            )
            self.assertTrue(res_x2["ok"])
            json_path = root / "configs" / "flows_seed.json"
            self.assertTrue(json_path.exists())
            saved_json = json.loads(json_path.read_text(encoding="utf-8"))
            self.assertAlmostEqual(saved_json["X2"]["displacement_mult"], 0.68)
            self.assertEqual(saved_json["X2"]["htf_bias_tf"], "4h")

            saved_db = PaperStore(root / "data" / "paper_trading.sqlite3").get_experimental_flow_configs()
            self.assertAlmostEqual(saved_db["X2"]["displacement_mult"], 0.68)
            self.assertEqual(saved_db["X2"]["htf_bias_tf"], "4h")

            b6_base_p = _write_manifest(
                root / "scratch" / "b6_base.json",
                [{**t, "flow_id": "B6", "symbol": "BTCUSDc"} for t in base_trades],
            )
            b6_good_p = _write_manifest(
                root / "scratch" / "b6_good.json",
                [{**t, "flow_id": "B6", "symbol": "BTCUSDc"} for t in cand_good_trades],
            )
            res_b6 = apply_verified_flow_update(
                "B6",
                {"displacement_mult": 0.66, "primary_rr": 1.65},
                baseline_manifest=b6_base_p,
                candidate_manifest=b6_good_p,
                root_dir=root,
            )
            self.assertTrue(res_b6["ok"])
            btc_json_path = root / "configs" / "flows_seed.json"
            self.assertTrue(btc_json_path.exists())
            saved_btc_json = json.loads(btc_json_path.read_text(encoding="utf-8"))
            self.assertAlmostEqual(saved_btc_json["B6"]["displacement_mult"], 0.66)
            self.assertAlmostEqual(saved_btc_json["B6"]["primary_rr"], 1.65)

            b1_base_p = _write_manifest(
                root / "scratch" / "b1_base.json",
                [{**t, "flow_id": "B1", "symbol": "BTCUSDc"} for t in base_trades],
            )
            b1_good_p = _write_manifest(
                root / "scratch" / "b1_good.json",
                [{**t, "flow_id": "B1", "symbol": "BTCUSDc"} for t in cand_good_trades],
            )
            res_b1 = apply_verified_flow_update(
                "B1",
                {"displacement_mult": 0.88, "primary_rr": 1.75},
                baseline_manifest=b1_base_p,
                candidate_manifest=b1_good_p,
                root_dir=root,
            )
            self.assertTrue(res_b1["ok"])
            self.assertAlmostEqual(res_b1["flow_ssot"]["key_params"]["displacement_mult"], 0.88)
            self.assertAlmostEqual(res_b1["flow_ssot"]["key_params"]["primary_rr"], 1.75)

            x5_base_p = _write_manifest(
                root / "scratch" / "x5_base.json",
                [{**t, "flow_id": "X5", "symbol": "XAUUSDc"} for t in base_trades],
            )
            x5_good_p = _write_manifest(
                root / "scratch" / "x5_good.json",
                [{**t, "flow_id": "X5", "symbol": "XAUUSDc"} for t in cand_good_trades],
            )
            res_x5 = apply_verified_flow_update(
                "X5",
                {"buffer_atr_mult": 0.62, "primary_rr": 1.50, "swing_left": 2},
                baseline_manifest=x5_base_p,
                candidate_manifest=x5_good_p,
                root_dir=root,
            )
            self.assertTrue(res_x5["ok"])
            self.assertAlmostEqual(res_x5["flow_ssot"]["key_params"]["buffer_atr_mult"], 0.62)
            self.assertAlmostEqual(res_x5["flow_ssot"]["key_params"]["primary_rr"], 1.50)
            self.assertEqual(res_x5["flow_ssot"]["key_params"]["swing_left"], 2)

            ab_drift_check = compare_manifests_programmatic(x5_base_p, x5_good_p, flows={"X5"})
            self.assertIn("sl_drift", ab_drift_check)
            self.assertIn("no_new_tail_sl_creep", ab_drift_check["sl_drift"])
            self.assertIn("drift_status", ab_drift_check["sl_drift"]["baseline"])
            self.assertIn("drift_status", ab_drift_check["sl_drift"]["candidate"])

            grad_drift_check = evaluate_graduation_gates(x5_good_p, root_dir=root)
            self.assertIn("sl_drift", grad_drift_check["flows"]["X5"])
            self.assertIn("drift_status", grad_drift_check["flows"]["X5"]["sl_drift"])

    def test_sl_drift_30d_sqlite_ssot_graduation_block_and_ab_tail_creep_hard_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            x2_iso_db = root / "data" / "xau_x2_paper_trading.sqlite3"
            now_utc = datetime.now(timezone.utc).replace(hour=12, minute=0, second=0, microsecond=0)

            for day_idx in range(1, 5):
                t_ms = int((now_utc - timedelta(days=12 - day_idx)).timestamp() * 1000)
                _insert_closed_trade(
                    x2_iso_db,
                    position_id=f"x2_early_tp_{day_idx}_a",
                    symbol="XAUUSDc",
                    side="buy",
                    realized_pnl=110.0,
                    closed_at_msc=t_ms,
                    origin="auto_x2",
                )
                _insert_closed_trade(
                    x2_iso_db,
                    position_id=f"x2_early_tp_{day_idx}_b",
                    symbol="XAUUSDc",
                    side="buy",
                    realized_pnl=95.0,
                    closed_at_msc=t_ms + 60_000,
                    origin="auto_x2",
                )

            for tail_idx in range(3):
                t_ms = int((now_utc - timedelta(days=3 - tail_idx)).timestamp() * 1000)
                _insert_closed_trade(
                    x2_iso_db,
                    position_id=f"x2_tail_sl_{tail_idx}_a",
                    symbol="XAUUSDc",
                    side="sell",
                    realized_pnl=-80.0,
                    closed_at_msc=t_ms,
                    origin="auto_x2",
                )
                _insert_closed_trade(
                    x2_iso_db,
                    position_id=f"x2_tail_sl_{tail_idx}_b",
                    symbol="XAUUSDc",
                    side="buy",
                    realized_pnl=-80.0,
                    closed_at_msc=t_ms + 60_000,
                    origin="auto_x2",
                )

            x3_iso_db = root / "data" / "xau_x3_paper_trading.sqlite3"
            for day_idx in range(8):
                t_ms = int((now_utc - timedelta(days=9 - day_idx)).timestamp() * 1000)
                store_x3 = PaperStore(x3_iso_db)
                store_x3.initialize(initial_balance=Decimal("4000"), leverage=500)
                conn = sqlite3.connect(str(x3_iso_db))
                try:
                    conn.execute(
                        "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
                        "opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) "
                        "VALUES (?, 'XAUUSDc', 'buy', '0.10', '2650.0', '2650.2', '2665.0', ?, '10.0', '2650.2', ?, 'stop_loss', '2.0')",
                        (f"x3_be_{day_idx}", t_ms - 300_000, t_ms),
                    )
                    conn.commit()
                finally:
                    conn.close()

            roster = get_flows_roster_ssot(root_dir=root)
            self.assertIn("X2", roster["creeping_sl_flows"])
            self.assertTrue(roster["flows"]["X2"]["sl_drift_30d"]["alert"])
            self.assertEqual(roster["flows"]["X2"]["sl_drift_30d"]["drift_status"], "CREEPING_SL_ALERT")
            self.assertNotIn("X3", roster["creeping_sl_flows"])
            self.assertFalse(roster["flows"]["X3"]["sl_drift_30d"]["alert"])
            self.assertEqual(roster["flows"]["X3"]["sl_drift_30d"]["sl_cnt"], 0)

            base_dt = datetime(2026, 11, 1, 9, 0, tzinfo=timezone.utc)
            creeping_paper_trades: list[dict[str, Any]] = []
            for d in range(8):
                for s in range(2):
                    en = (base_dt + timedelta(days=d, hours=s * 3)).isoformat()
                    ex = (base_dt + timedelta(days=d, hours=s * 3 + 1)).isoformat()
                    creeping_paper_trades.append(
                        _make_manifest_trade(
                            flow_id="X2",
                            symbol="XAUUSDc",
                            side="buy",
                            entry_utc=en,
                            exit_utc=ex,
                            entry=2650.0,
                            sl=2640.0,
                            tp=2668.0,
                            outcome="TP",
                            r_mult=1.8,
                        )
                    )
            for d in range(8, 11):
                slots_in_day = 2 if d < 10 else 1
                for s in range(slots_in_day):
                    en = (base_dt + timedelta(days=d, hours=s * 3)).isoformat()
                    ex = (base_dt + timedelta(days=d, hours=s * 3 + 1)).isoformat()
                    creeping_paper_trades.append(
                        _make_manifest_trade(
                            flow_id="X2",
                            symbol="XAUUSDc",
                            side="sell",
                            entry_utc=en,
                            exit_utc=ex,
                            entry=2650.0,
                            sl=2660.0,
                            tp=2632.0,
                            outcome="SL",
                            r_mult=-1.0,
                        )
                    )

            creeping_live_warn = [{**t, "flow_id": "B1", "symbol": "BTCUSDc"} for t in creeping_paper_trades]

            creeping_live_demote: list[dict[str, Any]] = []
            for d in range(5):
                for s in range(2):
                    en = (base_dt + timedelta(days=d, hours=s * 3)).isoformat()
                    ex = (base_dt + timedelta(days=d, hours=s * 3 + 1)).isoformat()
                    creeping_live_demote.append(
                        _make_manifest_trade(
                            flow_id="X1",
                            symbol="XAUUSDc",
                            side="buy",
                            entry_utc=en,
                            exit_utc=ex,
                            entry=2650.0,
                            sl=2640.0,
                            tp=2668.0,
                            outcome="TP",
                            r_mult=1.8,
                        )
                    )
            for d in range(6, 10):
                slots_in_day = 2 if d < 8 else 1
                for s in range(slots_in_day):
                    en = (base_dt + timedelta(days=d, hours=s * 3)).isoformat()
                    ex = (base_dt + timedelta(days=d, hours=s * 3 + 1)).isoformat()
                    creeping_live_demote.append(
                        _make_manifest_trade(
                            flow_id="X1",
                            symbol="XAUUSDc",
                            side="sell",
                            entry_utc=en,
                            exit_utc=ex,
                            entry=2650.0,
                            sl=2660.0,
                            tp=2632.0,
                            outcome="SL",
                            r_mult=-1.0,
                        )
                    )

            grad_mp = _write_manifest(
                root / "scratch" / "grad_creep.json",
                creeping_paper_trades + creeping_live_warn + creeping_live_demote,
            )
            grad_res = evaluate_graduation_gates(grad_mp, root_dir=root)

            x2_grad = grad_res["flows"]["X2"]
            self.assertEqual(x2_grad["n"], 21)
            self.assertGreater(x2_grad["net_r"], 10.0)
            self.assertGreater(x2_grad["pf"], 2.0)
            self.assertLessEqual(x2_grad["max_dd_r"], 6.5)
            self.assertGreaterEqual(x2_grad["tick_net_r"], 0.0)
            self.assertTrue(x2_grad["sl_drift"]["alert"])
            self.assertEqual(x2_grad["recommendation"], "KEEP_PAPER")
            self.assertFalse(x2_grad["meets_live_standard"])
            self.assertTrue(any("promotion_blocked: CREEPING_SL_ALERT" in r for r in x2_grad["reasons"]))

            b1_grad = grad_res["flows"]["B1"]
            self.assertTrue(b1_grad["sl_drift"]["alert"])
            self.assertGreater(b1_grad["h2_net_r"], 0.0)
            self.assertEqual(b1_grad["recommendation"], "KEEP_LIVE")
            self.assertTrue(b1_grad["creeping_sl_warning"])

            x1_grad = grad_res["flows"]["X1"]
            self.assertTrue(x1_grad["sl_drift"]["alert"])
            self.assertGreater(x1_grad["net_r"], 0.0)
            self.assertGreater(x1_grad["pf"], 1.50)
            self.assertLessEqual(x1_grad["max_dd_r"], 6.5)
            self.assertLessEqual(x1_grad["h2_net_r"], 0.0)
            self.assertEqual(x1_grad["recommendation"], "DEMOTE_TO_PAPER")

            self.assertIn("X2", grad_res["creeping_sl_alerts"])
            self.assertIn("B1", grad_res["creeping_sl_alerts"])
            self.assertIn("X1", grad_res["creeping_sl_alerts"])

            healthy_base_trades: list[dict[str, Any]] = [
                _make_manifest_trade(
                    flow_id="X4",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(days=0)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=0, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2680.0,
                    outcome="TP",
                    r_mult=3.0,
                ),
            ]
            for d in (1, 2, 3, 4):
                healthy_base_trades.append(
                    _make_manifest_trade(
                        flow_id="X4",
                        symbol="XAUUSDc",
                        side="sell",
                        entry_utc=(base_dt + timedelta(days=d)).isoformat(),
                        exit_utc=(base_dt + timedelta(days=d, hours=1)).isoformat(),
                        entry=2650.0,
                        sl=2660.0,
                        tp=2635.0,
                        outcome="SL",
                        r_mult=-1.0,
                    )
                )
            healthy_base_trades.append(
                _make_manifest_trade(
                    flow_id="X4",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(days=5)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=5, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2675.0,
                    outcome="TP",
                    r_mult=2.5,
                )
            )
            for d in range(6, 12):
                healthy_base_trades.append(
                    _make_manifest_trade(
                        flow_id="X4",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc=(base_dt + timedelta(days=d)).isoformat(),
                        exit_utc=(base_dt + timedelta(days=d, hours=1)).isoformat(),
                        entry=2650.0,
                        sl=2640.0,
                        tp=2662.0,
                        outcome="TP",
                        r_mult=1.2,
                    )
                )

            creep_cand_trades: list[dict[str, Any]] = [
                healthy_base_trades[0],
                healthy_base_trades[5],
                _make_manifest_trade(
                    flow_id="X4",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(days=6)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=6, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2710.0,
                    outcome="TP",
                    r_mult=6.0,
                ),
                _make_manifest_trade(
                    flow_id="X4",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(days=7)).isoformat(),
                    exit_utc=(base_dt + timedelta(days=7, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2710.0,
                    outcome="TP",
                    r_mult=6.0,
                ),
            ]
            for d in range(8, 12):
                creep_cand_trades.append(
                    _make_manifest_trade(
                        flow_id="X4",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc=(base_dt + timedelta(days=d)).isoformat(),
                        exit_utc=(base_dt + timedelta(days=d, hours=1)).isoformat(),
                        entry=2650.0,
                        sl=2640.0,
                        tp=2710.0,
                        outcome="SL",
                        r_mult=-1.0,
                    )
                )

            hb_mp = _write_manifest(root / "scratch" / "hb.json", healthy_base_trades)
            cc_mp = _write_manifest(root / "scratch" / "cc.json", creep_cand_trades)
            ab_creep = compare_manifests_programmatic(hb_mp, cc_mp, flows={"X4"})
            self.assertTrue(ab_creep["net_r_improved"])
            self.assertTrue(ab_creep["max_dd_ok"])
            self.assertTrue(ab_creep["rejected_expectancy_negative"])
            self.assertTrue(ab_creep["walk_forward_stable"])
            self.assertFalse(ab_creep["no_new_tail_sl_creep"])
            self.assertFalse(ab_creep["all_gates_passed"])

            with self.assertRaises(ValueError) as ctx_err:
                apply_verified_flow_update(
                    "X4",
                    {"displacement_mult": 0.62},
                    baseline_manifest=hb_mp,
                    candidate_manifest=cc_mp,
                    root_dir=root,
                )
            self.assertIn("no_new_tail_sl_creep=FAIL", str(ctx_err.exception))

            recovered_trades = [t for idx, t in enumerate(creep_cand_trades) if idx not in (4, 5, 6, 7)]
            rec_mp = _write_manifest(root / "scratch" / "rec.json", recovered_trades)
            ab_recovery = compare_manifests_programmatic(cc_mp, rec_mp, flows={"X4"})
            self.assertTrue(ab_recovery["no_new_tail_sl_creep"])
            self.assertTrue(ab_recovery["all_gates_passed"])

    def test_scalp_tick_coverage_gate_blocks_low_coverage_promotion_and_passes_high_coverage(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base_dt = datetime(2026, 11, 1, 8, 0, tzinfo=timezone.utc)

            low_cov_trades: list[dict[str, Any]] = []
            for i in range(20):
                dt_in = (base_dt + timedelta(days=i)).isoformat()
                dt_out = (base_dt + timedelta(days=i, hours=1)).isoformat()
                is_win = (i % 4) != 0
                low_cov_trades.append(
                    _make_manifest_trade(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc=dt_in,
                        exit_utc=dt_out,
                        entry=2650.0,
                        sl=2640.0,
                        tp=2665.0,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.5 if is_win else -1.0,
                        tick_exact=(i >= 18),
                    )
                )
                low_cov_trades.append(
                    _make_manifest_trade(
                        flow_id="T1",
                        symbol="USTECc",
                        side="buy",
                        entry_utc=dt_in,
                        exit_utc=dt_out,
                        entry=21000.0,
                        sl=20950.0,
                        tp=21075.0,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.5 if is_win else -1.0,
                        tick_exact=(i >= 18),
                    )
                )
                low_cov_trades.append(
                    _make_manifest_trade(
                        flow_id="E2",
                        symbol="EURUSDc",
                        side="buy",
                        entry_utc=dt_in,
                        exit_utc=dt_out,
                        entry=1.0800,
                        sl=1.0785,
                        tp=1.0825,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.5 if is_win else -1.0,
                        tick_exact=(i >= 18),
                    )
                )

            low_mp = _write_manifest(root / "scratch" / "run_low_cov.json", low_cov_trades)
            low_res = evaluate_graduation_gates(low_mp, root_dir=root)
            x2_low = low_res["flows"]["X2"]
            self.assertTrue(x2_low["is_scalp_tf"])
            self.assertEqual(x2_low["tick_n"], 2)
            self.assertAlmostEqual(x2_low["tick_coverage_pct"], 10.0)
            self.assertFalse(x2_low["ok_tick_coverage"])
            self.assertTrue(x2_low["low_tick_coverage_warning"])
            self.assertEqual(x2_low["recommendation"], "KEEP_PAPER")
            self.assertIn("X2", low_res["low_tick_coverage_flows"])

            t1_low = low_res["flows"]["T1"]
            self.assertTrue(t1_low["is_scalp_tf"])
            self.assertTrue(t1_low["low_tick_coverage_warning"])
            self.assertEqual(t1_low["recommendation"], "KEEP_LIVE")
            self.assertTrue(any("live_warning: low Tick-Exact coverage" in r for r in t1_low["reasons"]))

            e2_low = low_res["flows"]["E2"]
            self.assertFalse(e2_low["is_scalp_tf"])
            self.assertTrue(e2_low["ok_tick_coverage"])
            self.assertFalse(e2_low["low_tick_coverage_warning"])

            high_cov_trades: list[dict[str, Any]] = []
            for i in range(20):
                dt_in = (base_dt + timedelta(days=i)).isoformat()
                dt_out = (base_dt + timedelta(days=i, hours=1)).isoformat()
                is_win = (i % 4) != 0
                high_cov_trades.append(
                    _make_manifest_trade(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc=dt_in,
                        exit_utc=dt_out,
                        entry=2650.0,
                        sl=2640.0,
                        tp=2665.0,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.5 if is_win else -1.0,
                        tick_exact=(i >= 8),
                    )
                )
            high_mp = _write_manifest(root / "scratch" / "run_high_cov.json", high_cov_trades)
            high_res = evaluate_graduation_gates(high_mp, root_dir=root)
            x2_high = high_res["flows"]["X2"]
            self.assertEqual(x2_high["tick_n"], 12)
            self.assertAlmostEqual(x2_high["tick_coverage_pct"], 60.0)
            self.assertTrue(x2_high["ok_tick_coverage"])
            self.assertFalse(x2_high["low_tick_coverage_warning"])
            self.assertEqual(x2_high["recommendation"], "PROMOTE_TO_LIVE")

    def test_apply_verified_update_hot_reload_sync_and_offline_fallback(self) -> None:
        recorded: list[tuple[str, dict[str, Any]]] = []
        fail_mode = {"status": 200}

        class _MockHandler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
                recorded.append((self.path, json.loads(raw)))
                code = int(fail_mode["status"])
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"ok": code == 200}).encode("utf-8"))

            def log_message(self, fmt: str, *args: Any) -> None:
                return None

        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockHandler)
        port = int(server.server_address[1])
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                api_url = f"http://127.0.0.1:{port}"

                res_skip = apply_verified_flow_update("X2", {"enabled": False}, root_dir=root)
                self.assertTrue(res_skip["ok"])
                self.assertFalse(res_skip["hot_reload"]["attempted"])
                self.assertEqual(res_skip["hot_reload"]["status"], "skipped_isolated_root")
                self.assertEqual(len(recorded), 0)

                res_exp = apply_verified_flow_update(
                    "X2",
                    {"enabled": True},
                    root_dir=root,
                    api_url=api_url,
                )
                self.assertTrue(res_exp["ok"])
                self.assertTrue(res_exp["hot_reload"]["synced"])
                self.assertEqual(res_exp["hot_reload"]["status"], "synced")
                self.assertIn("live_api:hot_reload", res_exp["synced_layers"])
                self.assertEqual(recorded[-1][0], "/api/paper/experimental-flows/X2/config")
                self.assertEqual(recorded[-1][1], {"enabled": True})

                res_l1 = apply_verified_flow_update(
                    "X1",
                    {"enabled": True, "max_chase_atr": 2.0, "l1_align_setup": True},
                    require_ab_pass=False,
                    root_dir=root,
                    api_url=api_url,
                )
                self.assertTrue(res_l1["hot_reload"]["synced"])
                l1_paths = [p for p, _ in recorded[-2:]]
                self.assertEqual(l1_paths, ["/api/paper/auto/l1-config", "/api/paper/auto/timeframes"])
                self.assertAlmostEqual(recorded[-1][1]["max_chase_atr"], 2.0)
                self.assertTrue(recorded[-1][1]["l1_align_setup"])

                res_l2 = apply_verified_flow_update(
                    "X5",
                    {"enabled": False},
                    root_dir=root,
                    api_url=api_url,
                )
                self.assertTrue(res_l2["hot_reload"]["synced"])
                self.assertEqual(recorded[-1][0], "/api/paper/auto/l2-config")
                self.assertEqual(recorded[-1][1], {"symbol": "XAUUSDc", "l2_enabled": False})

                fail_mode["status"] = 500
                res_err = apply_verified_flow_update(
                    "X2",
                    {"enabled": False},
                    root_dir=root,
                    api_url=api_url,
                )
                self.assertTrue(res_err["ok"])
                self.assertFalse(res_err["hot_reload"]["synced"])
                self.assertEqual(res_err["hot_reload"]["status"], "http_error")
                self.assertEqual(res_err["hot_reload"]["http_status"], 500)

                res_disabled = apply_verified_flow_update(
                    "X2",
                    {"enabled": True},
                    root_dir=root,
                    hot_reload=False,
                    api_url=api_url,
                )
                self.assertFalse(res_disabled["hot_reload"]["attempted"])
                self.assertEqual(res_disabled["hot_reload"]["status"], "disabled")

                fail_mode["status"] = 200
                res_e1_exp = apply_verified_flow_update(
                    "E1",
                    {"max_setup_adx": 21.5, "htf_bias_tf": "4h"},
                    require_ab_pass=False,
                    root_dir=root,
                    api_url=api_url,
                )
                self.assertTrue(res_e1_exp["ok"])
                self.assertEqual(res_e1_exp["flow_ssot"]["timeframes"]["htf_bias_tf"], "4h")
                self.assertEqual(res_e1_exp["flow_ssot"]["config_sources"]["htf_bias_tf"], "sqlite_override")
                self.assertTrue(res_e1_exp["hot_reload"]["synced"])
                self.assertEqual(recorded[-1][0], "/api/paper/experimental-flows/E1/config")
                self.assertEqual(recorded[-1][1], {"max_setup_adx": 21.5, "htf_bias_tf": "4h"})

                with self.assertRaises(ValueError):
                    apply_verified_flow_update(
                        "E1",
                        {"bogus_unknown_param": 1.0},
                        require_ab_pass=False,
                        root_dir=root,
                        hot_reload=False,
                    )
        finally:
            server.shutdown()
            server.server_close()

        with tempfile.TemporaryDirectory() as tmp2:
            res_offline = apply_verified_flow_update(
                "X2",
                {"enabled": False},
                root_dir=Path(tmp2),
                api_url=f"http://127.0.0.1:{port}",
                hot_reload_timeout_sec=0.5,
            )
            self.assertTrue(res_offline["ok"])
            self.assertTrue(res_offline["hot_reload"]["attempted"])
            self.assertFalse(res_offline["hot_reload"]["synced"])
            self.assertEqual(res_offline["hot_reload"]["status"], "server_offline")

    def test_inspect_trade_xray_loads_from_data_ohlcv_when_parquet_ohlcv_is_empty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "data" / "parquet_ohlcv" / "3min").mkdir(parents=True, exist_ok=True)
            primary_store = ParquetOHLCVStore(str(root / "data" / "ohlcv"))
            t0 = pd.Timestamp("2026-11-15T06:00:00+00:00")
            for tf_name, step_min, n_bars in (("3min", 3, 90), ("9min", 9, 45), ("45min", 45, 25)):
                rows = [
                    {
                        "datetime": t0 + pd.Timedelta(minutes=step_min * i),
                        "open": 3650.0 + 0.1 * i,
                        "high": 3652.0 + 0.1 * i,
                        "low": 3648.0 + 0.1 * i,
                        "close": 3650.5 + 0.1 * i,
                        "volume": 100.0,
                    }
                    for i in range(n_bars)
                ]
                primary_store.save_frame(tf_name, "XAUUSDc", pd.DataFrame(rows))

            entry_ts = t0 + pd.Timedelta(hours=3)
            exit_ts = entry_ts + pd.Timedelta(minutes=25)
            mp = _write_manifest(
                root / "xray_x10_ohlcv.json",
                [
                    _make_manifest_trade(
                        flow_id="X10",
                        symbol="XAUUSDc",
                        side="sell",
                        entry_utc=entry_ts.isoformat(),
                        exit_utc=exit_ts.isoformat(),
                        entry=3655.0,
                        sl=3666.0,
                        tp=3635.2,
                        outcome="SL",
                        r_mult=-1.0,
                        note="ict_2022",
                    )
                ],
                start_utc=t0.isoformat(),
            )
            xray = inspect_trade_xray(mp, flow_id="X10", outcome_filter="SL", limit=3, root_dir=root)
            self.assertEqual(xray["count"], 1)
            tr_info = xray["trades"][0]
            self.assertEqual(tr_info["timeframes"]["trigger_tf"], "3min")
            self.assertEqual(tr_info["timeframes"]["setup_tf"], "9min")
            self.assertEqual(tr_info["timeframes"]["macro_tf"], "45min")
            self.assertGreater(len(tr_info["candles"]["trigger_tf"]["bars"]), 0)
            self.assertGreater(len(tr_info["candles"]["setup_tf"]["bars"]), 0)
            self.assertGreater(len(tr_info["candles"]["macro_tf"]["bars"]), 0)


if __name__ == "__main__":
    unittest.main()
