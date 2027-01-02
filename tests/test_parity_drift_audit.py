from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
from typing import Any
import unittest
from unittest.mock import patch

import pandas as pd

from app.paper_store import PaperStore
from tools.parity_drift_audit import (
    classify_parity_drift,
    load_closed_and_open_db_trades,
    main as parity_cli_main,
    render_parity_drift_markdown,
    run_parity_drift_audit,
)


def _ts_msc(iso_utc: str) -> int:
    dt = datetime.fromisoformat(iso_utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp() * 1000)


def _init_store(db_path: Path, balance: str = "4000") -> PaperStore:
    store = PaperStore(db_path)
    store.initialize(initial_balance=Decimal(balance), leverage=500)
    return store


def _insert_db_open_position(
    db_path: Path,
    *,
    position_id: str,
    symbol: str,
    side: str,
    entry_price: float,
    stop_loss: float,
    take_profit: float,
    opened_utc: str,
    origin: str | None = None,
    volume: float = 0.10,
) -> None:
    _init_store(db_path)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "INSERT INTO open_positions (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, opened_at_msc, margin_used) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, '10.0')",
            (
                position_id,
                symbol,
                side,
                str(volume),
                str(entry_price),
                str(stop_loss),
                str(take_profit),
                _ts_msc(opened_utc),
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


def _insert_db_closed_trade(
    db_path: Path,
    *,
    position_id: str,
    symbol: str,
    side: str,
    entry_price: float,
    stop_loss: float,
    take_profit: float,
    exit_price: float,
    opened_utc: str,
    closed_utc: str,
    reason: str,
    realized_pnl: float,
    origin: str | None = None,
    volume: float = 0.10,
) -> None:
    _init_store(db_path)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
            "opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, '10.0', ?, ?, ?, ?)",
            (
                position_id,
                symbol,
                side,
                str(volume),
                str(entry_price),
                str(stop_loss),
                str(take_profit),
                _ts_msc(opened_utc),
                str(exit_price),
                _ts_msc(closed_utc),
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


def _bt_trade(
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
    exit_px: float | None = None,
    tick_exact: bool = True,
    note: str = "order_block",
    lifecycle_note: str = "",
) -> dict[str, Any]:
    resolved_exit = exit_px if exit_px is not None else (tp if r_mult > 0 else sl)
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
        "exit_px": resolved_exit,
        "risk": abs(entry - sl),
        "volume": 0.10,
        "outcome": outcome,
        "r_mult": r_mult,
        "tick_exact": tick_exact,
        "note": note,
        "lifecycle_note": lifecycle_note,
    }


def _write_manifest(
    path: Path,
    trades: list[dict[str, Any]],
    *,
    start_utc: str = "2026-12-10T00:00:00+00:00",
    extra: dict[str, Any] | None = None,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {
        "schema_version": 1,
        "run_id": path.stem,
        "start_utc": start_utc,
        "trades": trades,
    }
    if extra:
        payload.update(extra)
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path


class ParityDriftAuditTests(unittest.TestCase):
    def test_all_five_categories_with_four_data_gates_and_buy_sell_symmetry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            main_db = data_dir / "paper_trading.sqlite3"
            x2_db = data_dir / "xau_x2_paper_trading.sqlite3"
            x3_db = data_dir / "xau_x3_paper_trading.sqlite3"
            x4_db = data_dir / "xau_x4_paper_trading.sqlite3"
            b2_db = data_dir / "btc_b2_paper_trading.sqlite3"

            _insert_db_closed_trade(
                main_db,
                position_id="live_b1_clean_buy",
                symbol="BTCUSDc",
                side="buy",
                entry_price=95005.0,
                stop_loss=94500.0,
                take_profit=95750.0,
                exit_price=95750.0,
                opened_utc="2026-12-10T02:00:10+00:00",
                closed_utc="2026-12-10T03:00:00+00:00",
                reason="take_profit",
                realized_pnl=1.18,
                origin="auto_smc",
            )
            _insert_db_closed_trade(
                main_db,
                position_id="live_x1_clean_sell_boundary",
                symbol="XAUUSDc",
                side="sell",
                entry_price=2650.0,
                stop_loss=2660.0,
                take_profit=2635.0,
                exit_price=2636.5,
                opened_utc="2026-12-10T04:00:05+00:00",
                closed_utc="2026-12-10T04:45:00+00:00",
                reason="take_profit",
                realized_pnl=1.08,
                origin="auto_smc",
            )

            _insert_db_closed_trade(
                x2_db,
                position_id="paper_x2_cost_drift",
                symbol="XAUUSDc",
                side="buy",
                entry_price=2652.5,
                stop_loss=2640.0,
                take_profit=2665.0,
                exit_price=2665.0,
                opened_utc="2026-12-10T06:00:08+00:00",
                closed_utc="2026-12-10T06:50:00+00:00",
                reason="take_profit",
                realized_pnl=80.0,
                origin="auto_x2",
            )

            _insert_db_closed_trade(
                x2_db,
                position_id="paper_x2_lifecycle_be",
                symbol="XAUUSDc",
                side="sell",
                entry_price=2660.0,
                stop_loss=2659.8,
                take_profit=2645.0,
                exit_price=2659.8,
                opened_utc="2026-12-10T08:00:03+00:00",
                closed_utc="2026-12-10T08:40:00+00:00",
                reason="stop_loss",
                realized_pnl=1.6,
                origin="auto_x2",
            )

            _insert_db_open_position(
                x3_db,
                position_id="paper_x3_carry_pre_window",
                symbol="XAUUSDc",
                side="buy",
                entry_price=2630.0,
                stop_loss=2620.0,
                take_profit=2655.0,
                opened_utc="2026-12-09T20:00:00+00:00",
                origin="auto_x3",
            )

            for idx, hr in enumerate((1, 3, 5), start=1):
                _insert_db_closed_trade(
                    b2_db,
                    position_id=f"b2_sl_{idx}",
                    symbol="BTCUSDc",
                    side="buy",
                    entry_price=95000.0,
                    stop_loss=94500.0,
                    take_profit=95800.0,
                    exit_price=94500.0,
                    opened_utc=f"2026-12-11T0{hr}:00:00+00:00",
                    closed_utc=f"2026-12-11T0{hr}:30:00+00:00",
                    reason="stop_loss",
                    realized_pnl=-80.0,
                    origin="auto_b2",
                )

            _insert_db_closed_trade(
                x4_db,
                position_id="x4_db_only_rogue",
                symbol="XAUUSDc",
                side="sell",
                entry_price=2680.0,
                stop_loss=2690.0,
                take_profit=2665.0,
                exit_price=2690.0,
                opened_utc="2026-12-11T16:00:00+00:00",
                closed_utc="2026-12-11T16:30:00+00:00",
                reason="stop_loss",
                realized_pnl=-80.0,
                origin="auto_x4",
            )

            ticks_dir = data_dir / "parquet_ticks" / "XAUUSDc"
            ticks_dir.mkdir(parents=True, exist_ok=True)
            t_gap_start = _ts_msc("2026-12-10T10:00:00+00:00")
            t_gap_end = _ts_msc("2026-12-10T10:05:00+00:00")
            t_normal_1 = _ts_msc("2026-12-11T14:00:00+00:00")
            t_normal_2 = _ts_msc("2026-12-11T14:00:10+00:00")
            t_tail = _ts_msc("2026-12-11T23:00:00+00:00")
            tick_rows = [
                {"time_msc": _ts_msc("2026-12-10T04:00:00+00:00"), "bid": 2650.0, "ask": 2650.2},
                {"time_msc": _ts_msc("2026-12-10T06:00:00+00:00"), "bid": 2650.0, "ask": 2650.2},
                {"time_msc": _ts_msc("2026-12-10T08:00:00+00:00"), "bid": 2660.0, "ask": 2660.2},
                {"time_msc": t_gap_start, "bid": 2655.0, "ask": 2655.2},
                {"time_msc": t_gap_end, "bid": 2656.0, "ask": 2656.2},
            ]
            cur_ms = t_gap_end + 30_000
            while cur_ms <= t_tail:
                tick_rows.append({"time_msc": cur_ms, "bid": 2660.0, "ask": 2660.2})
                cur_ms += 60_000
            tick_rows.extend(
                [
                    {"time_msc": t_normal_1, "bid": 2670.0, "ask": 2670.2},
                    {"time_msc": t_normal_2, "bid": 2670.1, "ask": 2670.3},
                ]
            )
            pd.DataFrame(tick_rows).sort_values("time_msc").to_parquet(ticks_dir / "20261210.parquet", index=False)

            (data_dir / "daily_liquidity_map.json").write_text(
                json.dumps(
                    {
                        "generated_at": "2026-12-10T00:00:00+00:00",
                        "news_blackout_windows": [
                            {
                                "title": "US CPI Tier-1",
                                "currencies": ["USD"],
                                "start_utc": "2026-12-10T13:10:00+00:00",
                                "end_utc": "2026-12-10T13:45:00+00:00",
                                "enabled": True,
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            bt_trades = [
                _bt_trade(
                    flow_id="B1",
                    symbol="BTCUSDc",
                    side="buy",
                    entry_utc="2026-12-10T02:00:00+00:00",
                    exit_utc="2026-12-10T03:00:00+00:00",
                    entry=95000.0,
                    sl=94500.0,
                    tp=95750.0,
                    outcome="TP",
                    r_mult=1.50,
                ),
                _bt_trade(
                    flow_id="X1",
                    symbol="XAUUSDc",
                    side="sell",
                    entry_utc="2026-12-10T04:00:00+00:00",
                    exit_utc="2026-12-10T04:45:00+00:00",
                    entry=2650.0,
                    sl=2660.0,
                    tp=2635.0,
                    outcome="TP",
                    r_mult=1.50,
                ),
                _bt_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc="2026-12-10T06:00:00+00:00",
                    exit_utc="2026-12-10T06:50:00+00:00",
                    entry=2650.0,
                    sl=2640.0,
                    tp=2665.0,
                    outcome="TP",
                    r_mult=1.50,
                ),
                _bt_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="sell",
                    entry_utc="2026-12-10T08:00:00+00:00",
                    exit_utc="2026-12-10T08:40:00+00:00",
                    entry=2660.0,
                    sl=2670.0,
                    tp=2645.0,
                    outcome="SL",
                    r_mult=-1.00,
                ),
                _bt_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc="2026-12-10T10:03:00+00:00",
                    exit_utc="2026-12-10T10:40:00+00:00",
                    entry=2655.0,
                    sl=2645.0,
                    tp=2670.0,
                    outcome="TP",
                    r_mult=1.50,
                    tick_exact=False,
                ),
                _bt_trade(
                    flow_id="X1",
                    symbol="XAUUSDc",
                    side="sell",
                    entry_utc="2026-12-10T13:30:00+00:00",
                    exit_utc="2026-12-10T14:00:00+00:00",
                    entry=2660.0,
                    sl=2670.0,
                    tp=2645.0,
                    outcome="TP",
                    r_mult=1.50,
                ),
                _bt_trade(
                    flow_id="X3",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc="2026-12-10T15:00:00+00:00",
                    exit_utc="2026-12-10T16:00:00+00:00",
                    entry=2640.0,
                    sl=2630.0,
                    tp=2655.0,
                    outcome="TP",
                    r_mult=1.50,
                ),
                _bt_trade(
                    flow_id="B2",
                    symbol="BTCUSDc",
                    side="buy",
                    entry_utc="2026-12-11T01:00:00+00:00",
                    exit_utc="2026-12-11T01:30:00+00:00",
                    entry=95000.0,
                    sl=94500.0,
                    tp=95800.0,
                    outcome="SL",
                    r_mult=-1.00,
                ),
                _bt_trade(
                    flow_id="B2",
                    symbol="BTCUSDc",
                    side="buy",
                    entry_utc="2026-12-11T03:00:00+00:00",
                    exit_utc="2026-12-11T03:30:00+00:00",
                    entry=95000.0,
                    sl=94500.0,
                    tp=95800.0,
                    outcome="SL",
                    r_mult=-1.00,
                ),
                _bt_trade(
                    flow_id="B2",
                    symbol="BTCUSDc",
                    side="buy",
                    entry_utc="2026-12-11T05:00:00+00:00",
                    exit_utc="2026-12-11T05:30:00+00:00",
                    entry=95000.0,
                    sl=94500.0,
                    tp=95800.0,
                    outcome="SL",
                    r_mult=-1.00,
                ),
                _bt_trade(
                    flow_id="B2",
                    symbol="BTCUSDc",
                    side="sell",
                    entry_utc="2026-12-11T10:00:00+00:00",
                    exit_utc="2026-12-11T11:00:00+00:00",
                    entry=94000.0,
                    sl=94500.0,
                    tp=93200.0,
                    outcome="TP",
                    r_mult=1.60,
                ),
                _bt_trade(
                    flow_id="X4",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc="2026-12-11T14:00:00+00:00",
                    exit_utc="2026-12-11T14:40:00+00:00",
                    entry=2670.0,
                    sl=2660.0,
                    tp=2685.0,
                    outcome="TP",
                    r_mult=1.50,
                ),
            ]

            manifest_p = _write_manifest(root / "scratch" / "run_all5.json", bt_trades)
            report = run_parity_drift_audit(manifest_path=manifest_p, root_dir=root)
            counts = report["summary"]["counts"]

            self.assertEqual(counts["MATCHED_CLEAN"], 5)
            self.assertEqual(counts["EXECUTION_COST_DRIFT"], 1)
            self.assertEqual(counts["LIFECYCLE_DRIFT"], 1)
            self.assertEqual(counts["BT_ONLY_DATA_OR_GATE"], 4)
            self.assertEqual(counts["LOGIC_PARITY_ALERT"], 2)
            self.assertEqual(report["status"], "ALERT")
            self.assertTrue(report["has_logic_parity_alert"])

            breakdown = report["summary"]["logic_alert_breakdown"]
            self.assertEqual(breakdown["BT_ONLY_UNEXPLAINED"], 1)
            self.assertEqual(breakdown["DB_ONLY_UNEXPLAINED"], 1)

            gate_items = [it for it in report["items"] if it["category"] == "BT_ONLY_DATA_OR_GATE"]
            gate_details = " | ".join(it["detail"] for it in gate_items)
            self.assertIn("tick_gap_gt_120s", gate_details)
            self.assertIn("news_blackout", gate_details)
            self.assertIn("carry_over_position_busy", gate_details)
            self.assertIn("flow_daily_stop_-3.0R", gate_details)

            md = render_parity_drift_markdown(report)
            self.assertIn("MATCHED_CLEAN", md)
            self.assertIn("BT_ONLY_UNEXPLAINED", md)
            self.assertIn("DB_ONLY_UNEXPLAINED", md)

    def test_mode_transition_cross_store_lookup_and_manual_exclusion(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            main_db = data_dir / "paper_trading.sqlite3"
            x2_iso_db = data_dir / "xau_x2_paper_trading.sqlite3"

            store = _init_store(main_db)
            store.save_experimental_flow_config("X2", {"live_mode": True})

            b1_state = store.get_auto_state("BTCUSDc")
            store.save_auto_state(
                replace(
                    b1_state,
                    enabled=True,
                    baseline_date="2026-12-10",
                    baseline_equity=Decimal("4000"),
                    l1_live_mode=False,
                ),
                symbol="BTCUSDc",
            )

            _insert_db_closed_trade(
                x2_iso_db,
                position_id="x2_before_promotion",
                symbol="XAUUSDc",
                side="buy",
                entry_price=2650.0,
                stop_loss=2640.0,
                take_profit=2665.0,
                exit_price=2665.0,
                opened_utc="2026-12-10T09:00:00+00:00",
                closed_utc="2026-12-10T09:30:00+00:00",
                reason="take_profit",
                realized_pnl=120.0,
                origin="auto_x2",
            )
            _insert_db_closed_trade(
                x2_iso_db,
                position_id="x2_manual_click",
                symbol="XAUUSDc",
                side="sell",
                entry_price=2655.0,
                stop_loss=2665.0,
                take_profit=2640.0,
                exit_price=2665.0,
                opened_utc="2026-12-10T11:00:00+00:00",
                closed_utc="2026-12-10T11:20:00+00:00",
                reason="stop_loss",
                realized_pnl=-80.0,
                origin="manual",
            )
            _insert_db_closed_trade(
                main_db,
                position_id="b1_before_demotion",
                symbol="BTCUSDc",
                side="sell",
                entry_price=95000.0,
                stop_loss=95500.0,
                take_profit=94250.0,
                exit_price=94250.0,
                opened_utc="2026-12-10T12:00:00+00:00",
                closed_utc="2026-12-10T13:00:00+00:00",
                reason="take_profit",
                realized_pnl=1.20,
                origin="auto_smc",
            )
            _insert_db_open_position(
                main_db,
                position_id="live_manual_ignored",
                symbol="BTCUSDc",
                side="buy",
                entry_price=95000.0,
                stop_loss=94000.0,
                take_profit=97000.0,
                opened_utc="2026-12-10T14:00:00+00:00",
                origin="manual",
            )

            bundle = load_closed_and_open_db_trades(
                root_dir=root,
                start_utc="2026-12-10T00:00:00+00:00",
                flows={"X2", "B1"},
            )
            self.assertEqual(len(bundle["window_trades"]), 2)
            by_fid = {t["flow_id"]: t for t in bundle["window_trades"]}
            self.assertTrue(by_fid["X2"]["from_secondary_store"])
            self.assertEqual(by_fid["X2"]["flow_requested_mode"], "LIVE")
            self.assertTrue(by_fid["B1"]["from_secondary_store"])
            self.assertEqual(by_fid["B1"]["flow_requested_mode"], "PAPER")

            manifest_p = _write_manifest(
                root / "scratch" / "run_transition.json",
                [
                    _bt_trade(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc="2026-12-10T09:00:00+00:00",
                        exit_utc="2026-12-10T09:30:00+00:00",
                        entry=2650.0,
                        sl=2640.0,
                        tp=2665.0,
                        outcome="TP",
                        r_mult=1.50,
                    ),
                    _bt_trade(
                        flow_id="B1",
                        symbol="BTCUSDc",
                        side="sell",
                        entry_utc="2026-12-10T12:00:00+00:00",
                        exit_utc="2026-12-10T13:00:00+00:00",
                        entry=95000.0,
                        sl=95500.0,
                        tp=94250.0,
                        outcome="TP",
                        r_mult=1.50,
                    ),
                ],
            )
            rep = run_parity_drift_audit(manifest_path=manifest_p, root_dir=root, flows={"X2", "B1"})
            self.assertEqual(rep["status"], "PASS")
            self.assertEqual(rep["summary"]["counts"]["MATCHED_CLEAN"], 2)
            self.assertEqual(rep["summary"]["counts"]["LOGIC_PARITY_ALERT"], 0)

    def test_alias_tables_paper_trade_history_and_cent_checkpoint_scaling(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            main_db = root / "data" / "paper_trading.sqlite3"
            main_db.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(main_db))
            try:
                conn.execute(
                    "CREATE TABLE live_session_checkpoints ("
                    "boundary_msc INTEGER, recorded_at_msc INTEGER, balance REAL, equity REAL, account_currency TEXT)"
                )
                conn.execute(
                    "INSERT INTO live_session_checkpoints VALUES (?, ?, 4000.0, 4000.0, 'USC')",
                    (_ts_msc("2026-12-10T00:00:00+00:00"), _ts_msc("2026-12-10T00:00:01+00:00")),
                )
                conn.execute(
                    "CREATE TABLE paper_trade_history ("
                    "position_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, volume REAL, "
                    "entry_price REAL, stop_loss REAL, take_profit REAL, opened_at_msc INTEGER, "
                    "exit_price REAL, closed_at_msc INTEGER, reason TEXT, realized_pnl REAL)"
                )
                conn.execute(
                    "CREATE TABLE paper_positions ("
                    "position_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, volume REAL, "
                    "entry_price REAL, stop_loss REAL, take_profit REAL, opened_at_msc INTEGER)"
                )
                conn.execute(
                    "CREATE TABLE paper_position_origins (position_id TEXT PRIMARY KEY, origin TEXT)"
                )
                conn.execute(
                    "INSERT INTO paper_trade_history VALUES (?, 'XAUUSDc', 'buy', 0.05, 2650.0, 2650.3, 2666.0, ?, 2666.0, ?, 'take_profit', 1.28)",
                    ("x5_tp_after_be", _ts_msc("2026-12-10T10:00:00+00:00"), _ts_msc("2026-12-10T11:00:00+00:00")),
                )
                conn.execute("INSERT INTO paper_position_origins VALUES ('x5_tp_after_be', 'auto_x5')")

                conn.execute(
                    "INSERT INTO paper_positions VALUES ('x5_open_now', 'XAUUSDc', 'sell', 0.05, 2670.0, 2680.0, 2654.0, ?)",
                    (_ts_msc("2026-12-10T15:00:00+00:00"),),
                )
                conn.execute("INSERT INTO paper_position_origins VALUES ('x5_open_now', 'auto_x5')")
                conn.commit()
            finally:
                conn.close()

            manifest_p = _write_manifest(
                root / "scratch" / "run_alias.json",
                [
                    _bt_trade(
                        flow_id="X5",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc="2026-12-10T10:00:00+00:00",
                        exit_utc="2026-12-10T11:00:00+00:00",
                        entry=2650.0,
                        sl=2640.0,
                        tp=2666.0,
                        outcome="TP",
                        r_mult=1.60,
                    ),
                    _bt_trade(
                        flow_id="X5",
                        symbol="XAUUSDc",
                        side="sell",
                        entry_utc="2026-12-10T15:00:15+00:00",
                        exit_utc="2026-12-10T15:00:15+00:00",
                        entry=2670.0,
                        sl=2680.0,
                        tp=2654.0,
                        outcome="OPEN",
                        r_mult=0.0,
                    ),
                ],
            )
            rep = run_parity_drift_audit(manifest_path=manifest_p, root_dir=root, flows={"X5"})
            self.assertEqual(rep["status"], "PASS")
            self.assertEqual(rep["summary"]["counts"]["MATCHED_CLEAN"], 2)

    def test_optimal_dp_pairing_and_trigger_tf_tolerance_boundaries(self) -> None:
        base_dt = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
        manifest_payload = {
            "run_id": "run_dp",
            "start_utc": "2026-12-10T00:00:00+00:00",
            "config_snapshot": {
                "symbols": {
                    "USDJPYc": {
                        "J1": {"trigger_tf": "30min"},
                    }
                }
            },
            "trades": [
                _bt_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(minutes=0)).isoformat(),
                    exit_utc=(base_dt + timedelta(minutes=20)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2665.0,
                    outcome="TP",
                    r_mult=1.5,
                ),
                _bt_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(base_dt + timedelta(minutes=9)).isoformat(),
                    exit_utc=(base_dt + timedelta(minutes=30)).isoformat(),
                    entry=2655.0,
                    sl=2645.0,
                    tp=2670.0,
                    outcome="TP",
                    r_mult=1.5,
                ),
                _bt_trade(
                    flow_id="J1",
                    symbol="USDJPYc",
                    side="sell",
                    entry_utc="2026-12-10T14:00:00+00:00",
                    exit_utc="2026-12-10T16:00:00+00:00",
                    entry=152.00,
                    sl=152.50,
                    tp=151.25,
                    outcome="TP",
                    r_mult=1.5,
                ),
                _bt_trade(
                    flow_id="J1",
                    symbol="USDJPYc",
                    side="buy",
                    entry_utc="2026-12-10T18:00:00+00:00",
                    exit_utc="2026-12-10T20:00:00+00:00",
                    entry=151.00,
                    sl=150.50,
                    tp=151.75,
                    outcome="TP",
                    r_mult=1.5,
                ),
            ],
        }
        db_list = [
            {
                "position_id": "x2_db_1",
                "flow_id": "X2",
                "symbol": "XAUUSDc",
                "side": "buy",
                "entry_utc": (base_dt + timedelta(minutes=8)).isoformat(),
                "exit_utc": (base_dt + timedelta(minutes=20)).isoformat(),
                "entry": 2650.0,
                "sl": 2640.0,
                "tp": 2665.0,
                "exit_px": 2665.0,
                "outcome": "TP",
                "r_mult": 1.5,
            },
            {
                "position_id": "x2_db_2",
                "flow_id": "X2",
                "symbol": "XAUUSDc",
                "side": "buy",
                "entry_utc": (base_dt + timedelta(minutes=18)).isoformat(),
                "exit_utc": (base_dt + timedelta(minutes=30)).isoformat(),
                "entry": 2655.0,
                "sl": 2645.0,
                "tp": 2670.0,
                "exit_px": 2670.0,
                "outcome": "TP",
                "r_mult": 1.5,
            },
            {
                "position_id": "j1_within_60m",
                "flow_id": "J1",
                "symbol": "USDJPYc",
                "side": "sell",
                "entry_utc": "2026-12-10T14:59:00+00:00",
                "exit_utc": "2026-12-10T16:00:00+00:00",
                "entry": 152.00,
                "sl": 152.50,
                "tp": 151.25,
                "exit_px": 151.25,
                "outcome": "TP",
                "r_mult": 1.5,
            },
            {
                "position_id": "j1_beyond_60m",
                "flow_id": "J1",
                "symbol": "USDJPYc",
                "side": "buy",
                "entry_utc": "2026-12-10T19:01:00+00:00",
                "exit_utc": "2026-12-10T20:00:00+00:00",
                "entry": 151.00,
                "sl": 150.50,
                "tp": 151.75,
                "exit_px": 151.75,
                "outcome": "TP",
                "r_mult": 1.5,
            },
        ]

        with tempfile.TemporaryDirectory() as tmp:
            rep = classify_parity_drift(manifest_payload, db_list, root_dir=Path(tmp))
            self.assertEqual(rep["summary"]["matched_pairs"], 3)
            self.assertEqual(rep["summary"]["counts"]["MATCHED_CLEAN"], 3)
            self.assertEqual(rep["summary"]["counts"]["LOGIC_PARITY_ALERT"], 2)

    def test_cli_strict_exit_code_0_vs_2_and_report_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            x2_db = data_dir / "xau_x2_paper_trading.sqlite3"

            _insert_db_closed_trade(
                x2_db,
                position_id="x2_ok_1",
                symbol="XAUUSDc",
                side="buy",
                entry_price=2650.0,
                stop_loss=2640.0,
                take_profit=2665.0,
                exit_price=2665.0,
                opened_utc="2026-12-10T10:00:00+00:00",
                closed_utc="2026-12-10T10:30:00+00:00",
                reason="take_profit",
                realized_pnl=120.0,
                origin="auto_x2",
            )
            manifest_p = _write_manifest(
                root / "scratch" / "run_cli.json",
                [
                    _bt_trade(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc="2026-12-10T10:00:00+00:00",
                        exit_utc="2026-12-10T10:30:00+00:00",
                        entry=2650.0,
                        sl=2640.0,
                        tp=2665.0,
                        outcome="TP",
                        r_mult=1.50,
                    )
                ],
            )
            out_json = root / "scratch" / "parity_audits" / "latest_drift.json"
            out_md = root / "reports" / "parity_drift_latest.md"

            rc_clean = parity_cli_main(
                [
                    "--manifest",
                    str(manifest_p),
                    "--root-dir",
                    str(root),
                    "--data-dir",
                    str(data_dir),
                    "--out-json",
                    str(out_json),
                    "--out-md",
                    str(out_md),
                    "--strict",
                ]
            )
            self.assertEqual(rc_clean, 0)
            self.assertTrue(out_json.exists())
            self.assertTrue(out_md.exists())
            parsed_clean = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(parsed_clean["status"], "PASS")
            self.assertEqual(parsed_clean["summary"]["counts"]["LOGIC_PARITY_ALERT"], 0)

            _insert_db_closed_trade(
                x2_db,
                position_id="x2_db_only_unexplained",
                symbol="XAUUSDc",
                side="sell",
                entry_price=2660.0,
                stop_loss=2670.0,
                take_profit=2645.0,
                exit_price=2670.0,
                opened_utc="2026-12-10T16:00:00+00:00",
                closed_utc="2026-12-10T16:25:00+00:00",
                reason="stop_loss",
                realized_pnl=-80.0,
                origin="auto_x2",
            )

            rc_alert = parity_cli_main(
                [
                    "--manifest",
                    str(manifest_p),
                    "--root-dir",
                    str(root),
                    "--data-dir",
                    str(data_dir),
                    "--out-json",
                    str(out_json),
                    "--out-md",
                    str(out_md),
                    "--strict",
                ]
            )
            self.assertEqual(rc_alert, 2)
            parsed_alert = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(parsed_alert["status"], "ALERT")
            self.assertEqual(parsed_alert["summary"]["counts"]["LOGIC_PARITY_ALERT"], 1)
            self.assertEqual(
                parsed_alert["logic_parity_alerts"][0]["sub_category"],
                "DB_ONLY_UNEXPLAINED",
            )
            self.assertIn("DB_ONLY_UNEXPLAINED", out_md.read_text(encoding="utf-8"))

            rc_non_strict = parity_cli_main(
                [
                    "--manifest",
                    str(manifest_p),
                    "--root-dir",
                    str(root),
                    "--data-dir",
                    str(data_dir),
                    "--no-write-reports",
                ]
            )
            self.assertEqual(rc_non_strict, 0)

    def test_backtest_events_outside_observed_db_coverage_are_data_scope_gates(self) -> None:
        manifest = {
            "schema_version": 1,
            "run_id": "old_backtest",
            "start_utc": "2026-01-01T00:00:00+00:00",
            "trades": [
                _bt_trade(
                    flow_id="B1",
                    symbol="BTCUSDc",
                    side="buy",
                    entry_utc="2026-01-02T01:00:00+00:00",
                    exit_utc="2026-01-02T02:00:00+00:00",
                    entry=90000.0,
                    sl=89500.0,
                    tp=91000.0,
                    outcome="TP",
                    r_mult=1.5,
                ),
                _bt_trade(
                    flow_id="B1",
                    symbol="BTCUSDc",
                    side="buy",
                    entry_utc="2026-12-10T01:00:00+00:00",
                    exit_utc="2026-12-10T02:00:00+00:00",
                    entry=100000.0,
                    sl=99500.0,
                    tp=101000.0,
                    outcome="TP",
                    r_mult=1.5,
                ),
            ],
        }
        db_trades = [
            {
                "position_id": "recent_b1",
                "flow_id": "B1",
                "symbol": "BTCUSDc",
                "side": "buy",
                "entry_utc": "2026-12-10T01:00:00+00:00",
                "exit_utc": "2026-12-10T02:00:00+00:00",
                "entry": 100000.0,
                "sl": 99500.0,
                "tp": 101000.0,
                "exit_px": 101000.0,
                "outcome": "TP",
                "r_mult": 1.5,
            }
        ]

        with tempfile.TemporaryDirectory() as tmp:
            report = classify_parity_drift(manifest, db_trades, root_dir=Path(tmp))
        self.assertEqual(report["summary"]["counts"]["LOGIC_PARITY_ALERT"], 0)
        self.assertEqual(report["summary"]["counts"]["BT_ONLY_DATA_OR_GATE"], 1)
        self.assertTrue(report["items"][0]["sub_category"].startswith("DB_WINDOW_OUT_OF_SCOPE"))

    def _coverage_manifest_and_db(self, bt_entry_utc: str, bt_exit_utc: str) -> tuple[dict, list]:
        manifest = {
            "schema_version": 1,
            "run_id": "coverage_case",
            "start_utc": "2026-12-01T00:00:00+00:00",
            "trades": [
                _bt_trade(
                    flow_id="B1",
                    symbol="BTCUSDc",
                    side="buy",
                    entry_utc=bt_entry_utc,
                    exit_utc=bt_exit_utc,
                    entry=100000.0,
                    sl=99500.0,
                    tp=101000.0,
                    outcome="TP",
                    r_mult=1.5,
                ),
                _bt_trade(
                    flow_id="B1",
                    symbol="BTCUSDc",
                    side="buy",
                    entry_utc="2026-12-10T02:00:00+00:00",
                    exit_utc="2026-12-10T03:00:00+00:00",
                    entry=100000.0,
                    sl=99500.0,
                    tp=101000.0,
                    outcome="TP",
                    r_mult=1.5,
                ),
            ],
        }
        db_trades = [
            {
                "position_id": "only_db",
                "flow_id": "B1",
                "symbol": "BTCUSDc",
                "side": "buy",
                "entry_utc": "2026-12-10T02:00:00+00:00",
                "exit_utc": "2026-12-10T03:00:00+00:00",
                "entry": 100000.0,
                "sl": 99500.0,
                "tp": 101000.0,
                "exit_px": 101000.0,
                "outcome": "TP",
                "r_mult": 1.5,
            }
        ]
        return manifest, db_trades

    def test_missed_trade_after_last_db_trade_stays_logic_alert(self) -> None:
        manifest, db_trades = self._coverage_manifest_and_db(
            "2026-12-10T20:00:00+00:00", "2026-12-10T21:00:00+00:00"
        )
        with tempfile.TemporaryDirectory() as tmp:
            report = classify_parity_drift(manifest, db_trades, root_dir=Path(tmp))
        self.assertEqual(report["summary"]["counts"]["LOGIC_PARITY_ALERT"], 1)

    def test_missed_trade_shortly_before_first_db_trade_stays_logic_alert(self) -> None:
        manifest, db_trades = self._coverage_manifest_and_db(
            "2026-12-10T00:30:00+00:00", "2026-12-10T01:30:00+00:00"
        )
        with tempfile.TemporaryDirectory() as tmp:
            report = classify_parity_drift(manifest, db_trades, root_dir=Path(tmp))
        self.assertEqual(report["summary"]["counts"]["LOGIC_PARITY_ALERT"], 1)

    def test_gap_exactly_at_threshold_is_not_excused(self) -> None:
        manifest, db_trades = self._coverage_manifest_and_db(
            "2026-12-03T02:00:00+00:00", "2026-12-03T03:00:00+00:00"
        )
        with tempfile.TemporaryDirectory() as tmp:
            report = classify_parity_drift(manifest, db_trades, root_dir=Path(tmp))
        self.assertEqual(report["summary"]["counts"]["LOGIC_PARITY_ALERT"], 1)

    def test_run_backtest_cli_invocation_and_fail_closed_missing_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(FileNotFoundError):
                run_parity_drift_audit(manifest_path=root / "missing.json", root_dir=root)

            def _fake_backtest_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                self.assertIn("--seed-carry-from-db", cmd)
                self.assertIn("--manifest-dir", cmd)
                m_dir_idx = cmd.index("--manifest-dir") + 1
                m_dir = Path(cmd[m_dir_idx])
                _write_manifest(m_dir / "run_generated_mock.json", [])
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with patch("tools.parity_drift_audit.subprocess.run", side_effect=_fake_backtest_run):
                rc = parity_cli_main(
                    [
                        "--run-backtest",
                        "--days",
                        "3.0",
                        "--flows",
                        "X2",
                        "--root-dir",
                        str(root),
                        "--strict",
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertTrue((root / "scratch" / "parity_audits" / "latest_drift.json").exists())
            self.assertTrue((root / "reports" / "parity_drift_latest.md").exists())

    def test_paper_break_even_high_dollar_pnl_and_floating_open_trade_match_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            e1_db = data_dir / "eur_e1_paper_trading.sqlite3"
            j1_db = data_dir / "jpy_j1_paper_trading.sqlite3"

            _insert_db_closed_trade(
                e1_db,
                position_id="e1_be_paper_4k",
                symbol="EURUSDc",
                side="sell",
                entry_price=1.07402,
                stop_loss=1.07382,
                take_profit=1.07216,
                exit_price=1.07383,
                opened_utc="2026-12-15T11:00:03+00:00",
                closed_utc="2026-12-15T14:01:04+00:00",
                reason="stop_loss",
                realized_pnl=14.15,
                origin="auto_l2",
            )
            _insert_db_open_position(
                j1_db,
                position_id="j1_open_floating_drawdown",
                symbol="USDJPYc",
                side="sell",
                entry_price=161.863,
                stop_loss=162.180,
                take_profit=161.458,
                opened_utc="2026-12-16T15:00:06+00:00",
                origin="exp_J1",
            )

            manifest_p = _write_manifest(
                root / "scratch" / "run_be_and_open.json",
                [
                    _bt_trade(
                        flow_id="E1",
                        symbol="EURUSDc",
                        side="sell",
                        entry_utc="2026-12-15T11:00:00+00:00",
                        exit_utc="2026-12-15T14:01:04+00:00",
                        entry=1.07401,
                        sl=1.07509,
                        tp=1.07216,
                        exit_px=1.07381,
                        outcome="BE",
                        r_mult=0.185,
                    ),
                    _bt_trade(
                        flow_id="J1",
                        symbol="USDJPYc",
                        side="sell",
                        entry_utc="2026-12-16T15:00:00+00:00",
                        exit_utc="2026-12-16T15:30:00+00:00",
                        entry=161.866,
                        sl=162.180,
                        tp=161.458,
                        exit_px=162.0544,
                        outcome="OPEN",
                        r_mult=-0.60,
                    ),
                ],
                start_utc="2026-12-15T00:00:00+00:00",
            )
            rep = run_parity_drift_audit(manifest_path=manifest_p, root_dir=root, flows={"E1", "J1"})
            self.assertEqual(rep["status"], "PASS")
            self.assertEqual(rep["summary"]["counts"]["MATCHED_CLEAN"], 2)
            self.assertEqual(rep["summary"]["counts"]["LIFECYCLE_DRIFT"], 0)
            self.assertEqual(rep["summary"]["counts"]["EXECUTION_COST_DRIFT"], 0)

    def test_live_journal_operational_blocks_and_ingestion_stalls_classify_as_data_or_gate_only(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            tuning_dir = data_dir / "tuning"
            logs_dir = root / "logs"
            tuning_dir.mkdir(parents=True, exist_ok=True)
            logs_dir.mkdir(parents=True, exist_ok=True)

            journal_lines = [
                json.dumps(
                    {
                        "logged_at": "2026-12-15T18:00:11+00:00",
                        "event": "blocked",
                        "symbol": "XAUUSDc",
                        "flow": "X8",
                        "gate": "risk_budget",
                        "reason": "Risk budget cannot support the symbol's minimum volume.",
                        "side": "buy",
                    }
                ),
                json.dumps(
                    {
                        "logged_at": "2026-12-15T19:00:05+00:00",
                        "event": "blocked",
                        "symbol": "XAUUSDc",
                        "flow": "X4",
                        "gate": "sl_chase_filter",
                        "reason": "Strategy gate divergence must never be excused.",
                        "side": "sell",
                    }
                ),
            ]
            (tuning_dir / "live_journal.jsonl").write_text("\n".join(journal_lines) + "\n", encoding="utf-8")
            (logs_dir / "app.log").write_text(
                "2026-12-15 22:24:45,434 [WARNING] app.ingestion: Mốc tick BTCUSDc trễ 286.6s (> 180s); trượt cửa sổ live về 180s gần nhất để tránh nghẽn batch.\n",
                encoding="utf-8",
            )

            manifest_p = _write_manifest(
                root / "scratch" / "run_journal_and_log.json",
                [
                    _bt_trade(
                        flow_id="X8",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc="2026-12-15T18:00:00+00:00",
                        exit_utc="2026-12-15T20:00:00+00:00",
                        entry=3719.41,
                        sl=3696.82,
                        tp=3747.41,
                        outcome="SL",
                        r_mult=-1.0,
                    ),
                    _bt_trade(
                        flow_id="B3",
                        symbol="BTCUSDc",
                        side="sell",
                        entry_utc="2026-12-15T15:20:00+00:00",
                        exit_utc="2026-12-15T18:00:00+00:00",
                        entry=44669.61,
                        sl=45690.34,
                        tp=43036.44,
                        outcome="SL",
                        r_mult=-1.0,
                    ),
                    _bt_trade(
                        flow_id="X4",
                        symbol="XAUUSDc",
                        side="sell",
                        entry_utc="2026-12-15T19:00:00+00:00",
                        exit_utc="2026-12-15T20:30:00+00:00",
                        entry=3710.0,
                        sl=3722.0,
                        tp=3690.0,
                        outcome="TP",
                        r_mult=1.5,
                    ),
                ],
                start_utc="2026-12-15T00:00:00+00:00",
                extra={"config_sha256": "deadbeef12345678"},
            )
            rep = run_parity_drift_audit(manifest_path=manifest_p, root_dir=root, flows={"X8", "B3", "X4"})
            self.assertEqual(rep["manifest_config_sha256"], "deadbeef12345678")
            self.assertEqual(rep["summary"]["counts"]["BT_ONLY_DATA_OR_GATE"], 2)
            self.assertEqual(rep["summary"]["counts"]["LOGIC_PARITY_ALERT"], 1)
            self.assertEqual(rep["logic_parity_alerts"][0]["flow_id"], "X4")

    def test_config_and_storage_audit_detects_hash_match_and_mismatch(self) -> None:
        from app.effective_config import resolve_effective_config_snapshot

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "data").mkdir(parents=True, exist_ok=True)
            (root / "configs").mkdir(parents=True, exist_ok=True)
            snap = resolve_effective_config_snapshot(
                db_path=root / "data" / "paper_trading.sqlite3",
                root_dir=root,
            )

            m_match = _write_manifest(
                root / "scratch" / "run_match.json",
                [],
                extra={"effective_config": {"config_hash": snap.config_hash}},
            )
            rep_match = run_parity_drift_audit(manifest_path=m_match, root_dir=root, flows={"X2"})
            audit_ok = rep_match["config_and_storage_audit"]
            self.assertTrue(audit_ok["config_hash_match"])
            self.assertFalse(audit_ok["degraded"])
            self.assertFalse(audit_ok["has_storage_collisions"])

            m_mismatch = _write_manifest(
                root / "scratch" / "run_mismatch.json",
                [],
                extra={"effective_config": {"config_hash": "stale_hash_000"}},
            )
            rep_mismatch = run_parity_drift_audit(manifest_path=m_mismatch, root_dir=root, flows={"X2"})
            self.assertFalse(rep_mismatch["config_and_storage_audit"]["config_hash_match"])

            m_absent = _write_manifest(root / "scratch" / "run_absent.json", [])
            rep_absent = run_parity_drift_audit(manifest_path=m_absent, root_dir=root, flows={"X2"})
            self.assertIsNone(rep_absent["config_and_storage_audit"]["config_hash_match"])

    def test_backtest_default_parity_flows_covers_all_ssot_flows(self) -> None:
        from app.configs import LIVE_SYMBOLS, core_slot_flow_id, get_symbol_profile
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS
        from scripts.backtest_live_parity import _default_parity_flows

        flows = _default_parity_flows()
        self.assertEqual(len(flows), len(set(flows)))
        expected = set()
        for sym in LIVE_SYMBOLS:
            prof = get_symbol_profile(sym)
            if prof is None:
                continue
            if prof.enable_luong_1:
                expected.add(core_slot_flow_id(sym, 1))
            if prof.enable_luong_2:
                expected.add(core_slot_flow_id(sym, 2))
        for cfg in DEFAULT_EXPERIMENTAL_FLOWS:
            expected.add(cfg.flow_id.strip().upper())

        self.assertEqual(set(flows), expected)
        for required in ("B8", "B9", "B10", "G4", "O3"):
            self.assertIn(required, flows)

    def test_estimate_closed_r_mult_prefers_tp_price_space_over_mismatched_one_r_unit(self) -> None:
        import sqlite3
        from tools.parity_drift_audit import _estimate_closed_r_mult

        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        row_sell = conn.execute("SELECT 1 AS dummy").fetchone()
        r_sell = _estimate_closed_r_mult(
            row_keys=set(row_sell.keys()),
            row=row_sell,
            side="sell",
            entry_px=3641.708,
            sl_px=3621.695,
            tp_px=3605.7,
            exit_px=3625.084,
            realized_pnl=160.6927,
            one_r_unit=1.0,
            primary_rr=1.8,
        )
        self.assertAlmostEqual(r_sell, 0.831, places=2)

        r_buy = _estimate_closed_r_mult(
            row_keys=set(row_sell.keys()),
            row=row_sell,
            side="buy",
            entry_px=3600.0,
            sl_px=3620.0,
            tp_px=3636.0,
            exit_px=3616.624,
            realized_pnl=166.24,
            one_r_unit=1.0,
            primary_rr=1.8,
        )
        self.assertAlmostEqual(r_buy, 0.831, places=2)
        conn.close()

    def test_db_only_trade_before_config_ledger_or_tf_migration_is_not_logic_parity_alert(self) -> None:
        from app.config_ledger import append_config_ledger_entry

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            main_db = data_dir / "paper_trading.sqlite3"
            _insert_db_closed_trade(
                main_db,
                position_id="b8_before_ui_tf_change",
                symbol="BTCUSDc",
                side="sell",
                entry_price=47076.0,
                stop_loss=47300.0,
                take_profit=46700.0,
                exit_price=47300.0,
                opened_utc="2026-12-24T00:30:03+00:00",
                closed_utc="2026-12-24T02:10:00+00:00",
                reason="stop_loss",
                realized_pnl=-100.0,
                origin="auto_b8",
            )
            _insert_db_closed_trade(
                main_db,
                position_id="x5_genuinely_unexplained_db_only",
                symbol="XAUUSDc",
                side="buy",
                entry_price=3620.0,
                stop_loss=3605.0,
                take_profit=3645.0,
                exit_price=3605.0,
                opened_utc="2026-12-24T09:00:02+00:00",
                closed_utc="2026-12-24T11:00:00+00:00",
                reason="stop_loss",
                realized_pnl=-80.0,
                origin="auto_l2",
            )

            append_config_ledger_entry(
                flow_id="B8",
                symbol="BTCUSDc",
                old_cfg={"flow_id": "B8", "symbol": "BTCUSDc", "trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"},
                new_cfg={"flow_id": "B8", "symbol": "BTCUSDc", "trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "45min"},
                actor="webapp_runtime",
                api_synced=True,
                data_dir_or_db=main_db,
                now_utc=datetime(2026, 12, 24, 15, 28, 39, tzinfo=timezone.utc),
            )

            manifest_p = _write_manifest(
                root / "scratch" / "run_db_only_mig.json",
                [],
                start_utc="2026-12-24T00:00:00+00:00",
                extra={
                    "generated_at_utc": "2026-12-24T21:10:00+00:00",
                    "config_snapshot": {
                        "experimental_flows": {
                            "B8": {"symbol": "BTCUSDc", "trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "45min"},
                            "X5": {"symbol": "XAUUSDc", "trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"},
                        }
                    },
                },
            )
            rep = run_parity_drift_audit(manifest_path=manifest_p, root_dir=root, flows={"B8", "X5"})
            by_flow = {it["flow_id"]: it for it in rep["items"]}
            self.assertEqual(by_flow["B8"]["category"], "BT_ONLY_DATA_OR_GATE")
            self.assertEqual(by_flow["B8"]["sub_category"], "DB_ONLY_CONFIG_MIGRATED")
            self.assertEqual(rep["per_flow"]["B8"]["LOGIC_PARITY_ALERT"], 0)
            self.assertEqual(by_flow["X5"]["category"], "LOGIC_PARITY_ALERT")
            self.assertEqual(by_flow["X5"]["sub_category"], "DB_ONLY_UNEXPLAINED")
            self.assertEqual(rep["summary"]["counts"]["LOGIC_PARITY_ALERT"], 1)


if __name__ == "__main__":
    unittest.main()
