from __future__ import annotations

from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import importlib.util
import io
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.lifecycle_contract import (
    EVENT_BE_ARMED,
    EVENT_DEFENSIVE_LOCK,
    EVENT_EXIT_SL,
    EVENT_EXIT_TP,
    EVENT_PARTIAL_CLOSE,
    EVENT_TP_EXTEND,
    validate_event_sequence,
)
from app.liquidity_context import TieredDOLResult
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from app.smc_strategy import (
    ContextGateDecision,
    EnrichedPOI,
    SMCZone,
)
import purge_old_data as pod
import tuning_build_dataset as tbd
import tuning_common as tc
import tuning_report as tr
import update_smc_params as usp
from tools import agent_bus
from tools import parity_drift_audit as pda
from tools.radartrading_ops import boss_ops


def _load_skill_module(mod_name: str, rel_path: str):
    full_path = ROOT / rel_path
    spec = importlib.util.spec_from_file_location(mod_name, full_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


entry_autopsy_mod = _load_skill_module(
    "quant_skill_entry_autopsy",
    ".agents/skills/quant-entry-optimizer/scripts/entry_autopsy.py",
)
ab_compare_mod = _load_skill_module(
    "quant_skill_ab_compare",
    ".agents/skills/quant-entry-optimizer/scripts/ab_compare_manifests.py",
)


def _ts_msc(iso_utc: str) -> int:
    dt = datetime.fromisoformat(iso_utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp() * 1000)


def _build_trending_frames(
    start_iso: str = "2026-11-01T00:00:00Z",
    periods_trig: int = 1600,
    trig_freq: str = "15min",
    setup_freq: str = "1h",
    macro_freq: str = "4h",
    base_px: float = 3500.0,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    rng = np.random.default_rng(7)
    idx_t = pd.date_range(start_iso, periods=periods_trig, freq=trig_freq, tz="UTC")
    steps = rng.normal(0, 3.0, len(idx_t)) + 0.8 * np.sin(np.arange(len(idx_t)) / 150.0)
    close = base_px + np.cumsum(steps)
    open_ = np.r_[close[0], close[:-1]]
    high = np.maximum(open_, close) + rng.uniform(0.5, 3.0, len(idx_t))
    low = np.minimum(open_, close) - rng.uniform(0.5, 3.0, len(idx_t))
    df_t = pd.DataFrame(
        {
            "datetime": idx_t,
            "open": open_,
            "high": high,
            "low": low,
            "close": close,
            "volume": 100.0,
        }
    )
    agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    df_s = df_t.set_index("datetime").resample(setup_freq).agg(agg).dropna().reset_index()
    df_m = df_t.set_index("datetime").resample(macro_freq).agg(agg).dropna().reset_index()
    return df_t, df_s, df_m


def _insert_open_position_raw(
    db_path: Path,
    *,
    position_id: str,
    symbol: str,
    side: str,
    entry_price: float,
    stop_loss: float,
    take_profit: float,
    opened_utc: str,
    origin: str,
) -> None:
    store = PaperStore(db_path)
    store.initialize(initial_balance=Decimal("4000"), leverage=500)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "INSERT INTO open_positions (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, opened_at_msc, margin_used) "
            "VALUES (?, ?, ?, '0.02', ?, ?, ?, ?, '10.0')",
            (
                position_id,
                symbol,
                side,
                str(entry_price),
                str(stop_loss),
                str(take_profit),
                _ts_msc(opened_utc),
            ),
        )
        conn.execute(
            "INSERT INTO paper_position_owners (position_id, origin, cycle_id, fill_index) VALUES (?, ?, NULL, 1)",
            (position_id, origin),
        )
        conn.commit()
    finally:
        conn.close()


class Wave2OpsTuningFixesTests(unittest.TestCase):
    def test_ops01_builder_version_and_market_context_gate_in_replay_specialized_flow(self) -> None:
        self.assertGreaterEqual(int(tc.BUILDER_VERSION), 33)
        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        df_t, df_s, df_m = _build_trending_frames()
        base_cfg = replace(
            cfgs["X2"],
            trigger_tf="15min",
            setup_tf="1h",
            macro_tf="4h",
            htf_bias_tf=None,
            london_ny_only=False,
            tp_mode="legacy_rr",
        )
        allow_all = ContextGateDecision(
            allowed=True,
            reason="ok",
            origin_ok=True,
            phase_ok=True,
            accum_ok=True,
        )
        block_all = ContextGateDecision(
            allowed=False,
            reason="blocked by context gate",
            origin_ok=False,
            phase_ok=True,
            accum_ok=True,
        )
        seen_ctx_calls: list[tuple[str, str]] = []

        def _allow_recorder(ctx, *, poi_kind: str, side: str, trigger_tf: str = "15min"):
            seen_ctx_calls.append((poi_kind, side))
            return allow_all

        def _allow_sell_only(ctx, *, poi_kind: str, side: str, trigger_tf: str = "15min"):
            return allow_all if side == "sell" else block_all

        with patch.object(tbd, "evaluate_flow_context_gate", side_effect=_allow_recorder):
            rows_allowed = tbd.replay_specialized_flow(
                base_cfg, (df_t, df_s, df_m), 2, [0.12], df_t["datetime"].iloc[200]
            )
        self.assertGreater(len(rows_allowed), 0)
        self.assertGreater(len(seen_ctx_calls), 0)

        with patch.object(tbd, "evaluate_flow_context_gate", return_value=block_all):
            rows_blocked = tbd.replay_specialized_flow(
                base_cfg, (df_t, df_s, df_m), 2, [0.12], df_t["datetime"].iloc[200]
            )
        self.assertEqual(rows_blocked, [])

        with patch.object(tbd, "evaluate_flow_context_gate", side_effect=_allow_sell_only):
            rows_sell_only = tbd.replay_specialized_flow(
                base_cfg, (df_t, df_s, df_m), 2, [0.12], df_t["datetime"].iloc[200]
            )
        self.assertTrue(all(r["side"] == "sell" for r in rows_sell_only))
        self.assertLess(len(rows_sell_only), len(rows_allowed))

    def test_ops02_smc_poi_stack_breathing_trigger_invalidation_stack_limit_and_antitrap(self) -> None:
        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        idx_t = pd.date_range("2026-11-12T00:00:00Z", periods=1400, freq="5min", tz="UTC")
        base_o = np.full(len(idx_t), 3505.0)
        base_h = np.full(len(idx_t), 3506.5)
        base_l = np.full(len(idx_t), 3503.5)
        base_c = np.full(len(idx_t), 3505.5)
        base_l[1388] = 3495.0
        base_c[1388] = 3495.2
        base_o[1388] = 3502.0
        base_h[1388] = 3502.5
        base_o[1390] = 3500.2
        base_l[1390] = 3499.5
        base_h[1390] = 3503.8
        base_c[1390] = 3503.2
        df_t = pd.DataFrame(
            {"datetime": idx_t, "open": base_o, "high": base_h, "low": base_l, "close": base_c, "volume": 100.0}
        )
        agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        df_s = df_t.set_index("datetime").resample("1h").agg(agg).dropna().reset_index()
        df_m = df_t.set_index("datetime").resample("4h").agg(agg).dropna().reset_index()

        formed_base = pd.Timestamp("2026-11-16T06:00:00Z")
        zones_5 = []
        for k in range(5):
            ft = formed_base + pd.Timedelta(hours=k)
            zl = 3499.0 - k * 0.1 if k < 4 else 3480.0
            zu = zl + 2.5
            z_obj = SMCZone(
                kind="order_block",
                side="buy",
                lower=zl,
                upper=zu,
                formed_at=ft,
                confirmed_at=ft + pd.Timedelta(hours=1),
            )
            zones_5.append(
                EnrichedPOI(
                    zone=z_obj,
                    width_atr=0.8,
                    has_imbalance_or_disp=True,
                    has_ob_fvg_overlap=True,
                    dr_pos=0.25,
                    prior_touches=0,
                    deep_mitigated=False,
                )
            )
        active_zone_target = SMCZone(
            kind="order_block",
            side="buy",
            lower=3499.0,
            upper=3501.5,
            formed_at=pd.Timestamp("2026-11-16T10:00:00Z"),
            confirmed_at=pd.Timestamp("2026-11-16T11:00:00Z"),
        )
        ep_target = EnrichedPOI(
            zone=active_zone_target,
            width_atr=0.8,
            has_imbalance_or_disp=True,
            has_ob_fvg_overlap=True,
            dr_pos=0.20,
            prior_touches=0,
            deep_mitigated=False,
        )
        all_6_pois = zones_5 + [ep_target]

        x1_cfg = replace(
            cfgs["X1"],
            trigger_tf="5min",
            setup_tf="1h",
            macro_tf="4h",
            london_ny_only=False,
            tp_mode="legacy_rr",
            min_opposing_htf_ob_room_r=None,
            max_macro_e21_counter_atr=None,
            max_setup_e21_stretch_atr=None,
            trigger_invalidation=False,
            retest_window_bars=5,
            max_chase_atr=4.0,
            max_mss_body_atr=4.0,
        )
        allow_ctx = ContextGateDecision(allowed=True, reason="ok", origin_ok=True, phase_ok=True, accum_ok=True)

        with (
            patch.object(tbd, "determine_structure_bias", return_value="buy"),
            patch.object(tbd, "find_institutional_pois", return_value=all_6_pois),
            patch.object(tbd, "has_mss_displacement", return_value=True),
            patch.object(tbd, "evaluate_flow_context_gate", return_value=allow_ctx),
            patch.object(tbd, "check_smart_antitrap_shield", return_value=(None, None)) as mock_shield,
        ):
            rows_no_trig_inv = tbd.replay_specialized_flow(
                x1_cfg, (df_t, df_s, df_m), 2, [0.12], idx_t[1385]
            )
            self.assertGreater(len(rows_no_trig_inv), 0)
            self.assertGreater(mock_shield.call_count, 0)

            rows_trig_inv_on = tbd.replay_specialized_flow(
                replace(x1_cfg, trigger_invalidation=True), (df_t, df_s, df_m), 2, [0.12], idx_t[1385]
            )
            self.assertLess(len(rows_trig_inv_on), len(rows_no_trig_inv))

        with (
            patch.object(tbd, "determine_structure_bias", return_value="buy"),
            patch.object(tbd, "find_institutional_pois", return_value=all_6_pois),
            patch.object(tbd, "has_mss_displacement", return_value=True),
            patch.object(tbd, "evaluate_flow_context_gate", return_value=allow_ctx),
            patch.object(tbd, "check_smart_antitrap_shield", return_value=("weak_doji_vs_impulse", "blocked")),
        ):
            rows_shield_blocked = tbd.replay_specialized_flow(
                x1_cfg, (df_t, df_s, df_m), 2, [0.12], idx_t[1385]
            )
            self.assertEqual(rows_shield_blocked, [])

    def test_ops02_no_legacy_dual_scan_and_unified_core_slot_cooldowns(self) -> None:
        self.assertEqual(tc.undelegated_legacy_core_slots("XAUUSDc"), (False, False, ["X1", "X5"]))
        self.assertEqual(tc.undelegated_legacy_core_slots("BTCUSDc"), (False, False, ["B1"]))
        self.assertEqual(tc.undelegated_legacy_core_slots("EURUSDc"), (False, False, ["E1"]))
        self.assertEqual(tc.undelegated_legacy_core_slots("GBPUSDc"), (False, False, ["G1"]))
        self.assertEqual(tc.undelegated_legacy_core_slots("USDJPYc"), (False, False, []))

        now_utc = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            pc_path = td_p / "param_changes.jsonl"
            events = [
                {
                    "logged_at": (now_utc - timedelta(hours=12)).isoformat(),
                    "symbol": "XAUUSDc",
                    "param": "displacement_mult",
                    "old": 0.55,
                    "new": 0.65,
                },
                {
                    "logged_at": (now_utc - timedelta(hours=8)).isoformat(),
                    "symbol": "XAUUSDc",
                    "flow": "X5",
                    "param": "max_penetration_atr",
                    "old": 0.85,
                    "new": 0.75,
                },
                {
                    "logged_at": (now_utc - timedelta(hours=6)).isoformat(),
                    "symbol": "EURUSDc",
                    "flow": "E1",
                    "param": "swing_left",
                    "old": 2,
                    "new": 3,
                },
                {
                    "logged_at": (now_utc - timedelta(hours=4)).isoformat(),
                    "symbol": "XAUUSDc",
                    "flow": "X6",
                    "param": "min_wick_body_ratio",
                    "old": 1.2,
                    "new": 1.4,
                },
            ]
            pc_path.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")

            with patch.object(tr, "PARAM_CHANGES_PATH", pc_path):
                cds = tr.active_cooldowns(now_utc)

            self.assertIn(("XAUUSDC", "displacement_mult"), cds)
            self.assertIn(("XAUUSDC:X1", "displacement_mult"), cds)
            self.assertIn(("XAUUSDC:X5", "max_penetration_atr"), cds)
            self.assertIn(("XAUUSDC", "max_penetration_atr"), cds)
            self.assertIn(("EURUSDC:E1", "swing_left"), cds)
            self.assertIn(("EURUSDC", "swing_left"), cds)
            self.assertIn(("XAUUSDC:X6", "min_wick_body_ratio"), cds)
            self.assertNotIn(("XAUUSDC", "min_wick_body_ratio"), cds)
            self.assertNotIn(("XAUUSDC:X5", "min_wick_body_ratio"), cds)

            fake_meta = {"trading_days": 14.0, "signature": {"builder": 33}}
            meta_file = td_p / "XAUUSDC_meta.json"
            meta_file.write_text(json.dumps(fake_meta), encoding="utf-8")
            with (
                patch.object(tr, "meta_path", return_value=meta_file),
                patch.object(tr, "dataset_path", return_value=td_p / "XAUUSDC_signals.parquet"),
            ):
                md_txt, summ = tr.analyze_symbol("XAUUSDc", 14, cds)
            self.assertTrue(summ["specialized_only"])
            self.assertEqual(summ["delegated_core_flows"], ["X1", "X5"])
            self.assertEqual(summ["decisions"], {})
            self.assertEqual(summ["apply"], [])
            self.assertIn("X1, X5", md_txt)

    def test_ops03_update_smc_params_open_position_lock_fail_closed_and_core_slot_parity_isolation(self) -> None:
        seed_src = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            (ws / "configs").mkdir(parents=True, exist_ok=True)
            (ws / "data" / "agent_bus").mkdir(parents=True, exist_ok=True)
            (ws / "data" / "tuning").mkdir(parents=True, exist_ok=True)
            seed_file = ws / "configs" / "flows_seed.json"
            seed_file.write_text(json.dumps(seed_src, indent=2, ensure_ascii=False), encoding="utf-8")
            seed_before = seed_file.read_text(encoding="utf-8")

            main_db = ws / "data" / "paper_trading.sqlite3"
            PaperStore(main_db).initialize(initial_balance=Decimal("4000"), leverage=500)
            x1_iso_db = ws / "data" / "xau_x1_paper_trading.sqlite3"
            _insert_open_position_raw(
                x1_iso_db,
                position_id="POS_X1_OPEN",
                symbol="XAUUSDc",
                side="buy",
                entry_price=3600.0,
                stop_loss=3588.0,
                take_profit=3620.0,
                opened_utc="2026-12-28T10:00:00Z",
                origin="auto_x1",
            )
            chg_path = ws / "data" / "tuning" / "param_changes.jsonl"

            with self.assertRaises(usp.OpenPositionLockError):
                usp.update_specialized_flow_params(
                    flow_id="X1",
                    symbol="XAUUSDc",
                    displacement_mult=0.72,
                    db_path=main_db,
                    seed_path=seed_file,
                    changes_path=chg_path,
                    api_url="http://127.0.0.1:9",
                    root_dir=ws,
                )
            self.assertEqual(seed_file.read_text(encoding="utf-8"), seed_before)
            self.assertFalse(chg_path.exists())

            with self.assertRaises(usp.OpenPositionLockError):
                usp.update_params(
                    symbol="XAUUSDc",
                    displacement_mult=0.72,
                    db_path=main_db,
                    seed_path=seed_file,
                    api_url="http://127.0.0.1:9",
                    root_dir=ws,
                )
            self.assertEqual(seed_file.read_text(encoding="utf-8"), seed_before)

            res_x6_ok = usp.update_specialized_flow_params(
                flow_id="X6",
                symbol="XAUUSDc",
                max_penetration_atr=0.78,
                db_path=main_db,
                seed_path=seed_file,
                changes_path=chg_path,
                api_url="http://127.0.0.1:9",
                root_dir=ws,
            )
            self.assertEqual(res_x6_ok["new"]["max_penetration_atr"], 0.78)

            b5_iso_db = ws / "data" / "btc_b5_paper_trading.sqlite3"
            b5_iso_db.write_bytes(b"NOT_A_VALID_SQLITE_FILE")
            seed_mid = seed_file.read_text(encoding="utf-8")
            with self.assertRaises(usp.OpenPositionLockError):
                usp.update_specialized_flow_params(
                    flow_id="B5",
                    symbol="BTCUSDc",
                    max_penetration_atr=0.75,
                    db_path=main_db,
                    seed_path=seed_file,
                    changes_path=chg_path,
                    api_url="http://127.0.0.1:9",
                    root_dir=ws,
                )
            self.assertEqual(seed_file.read_text(encoding="utf-8"), seed_mid)
            b5_iso_db.unlink()

            locks_file = agent_bus.BusPaths(ws).locks
            locks_file.write_text(
                json.dumps(
                    {
                        "locks": [
                            {
                                "flow": "X9",
                                "symbol": "XAUUSDC",
                                "reason": "LOGIC_PARITY_ALERT=1",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(usp.enforce_parity_lock(None, "XAUUSDc", None, root=ws, l1_only=True, l2_only=False), 0)
            self.assertEqual(usp.enforce_parity_lock("X9", "XAUUSDc", None, root=ws), 4)

            locks_file.write_text(
                json.dumps(
                    {
                        "locks": [
                            {
                                "flow": "X1",
                                "symbol": "XAUUSDC",
                                "reason": "LOGIC_PARITY_ALERT=1",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(usp.enforce_parity_lock(None, "XAUUSDc", None, root=ws, l1_only=True, l2_only=False), 4)

            locks_file.write_text(json.dumps({"locks": []}), encoding="utf-8")
            with (
                patch.object(
                    sys,
                    "argv",
                    [
                        "update_smc_params.py",
                        "--symbol",
                        "BTCUSDc",
                        "--flow",
                        "B5",
                        "--max-penetration",
                        "0.82",
                        "--db-path",
                        str(main_db),
                        "--seed-path",
                        str(seed_file),
                        "--no-log-cooldown",
                    ],
                ),
                patch.object(usp, "BASE_DIR", ws),
                patch("urllib.request.urlopen", side_effect=OSError("offline")),
            ):
                rc = usp.main()
            self.assertEqual(rc, 0)
            seed_after_cli = json.loads(seed_file.read_text(encoding="utf-8"))
            self.assertAlmostEqual(float(seed_after_cli["B5"]["max_penetration_atr"]), 0.82)

    def test_ops05_tiered_clear_path_dol_rr_grid_independent_skip_and_quote_entry_risk(self) -> None:
        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        df_t, df_s, df_m = _build_trending_frames()
        dol_cfg = replace(
            cfgs["X2"],
            trigger_tf="15min",
            setup_tf="1h",
            macro_tf="4h",
            htf_bias_tf=None,
            london_ny_only=False,
            tp_mode="tiered_clear_path_dol",
            primary_rr=1.80,
        )
        seen_dol_args: list[tuple[str, float, float, float]] = []

        def _fake_select_dol(
            *,
            side: str,
            entry: float,
            risk: float,
            primary_rr: float,
            **_kw,
        ):
            seen_dol_args.append((side, float(entry), float(risk), float(primary_rr)))
            if float(primary_rr) > 1.65:
                return TieredDOLResult(
                    target=None,
                    effective_rr=0.0,
                    dol_tag="none",
                    rejected_gate="wall_4h_ob",
                )
            tgt = (float(entry) + float(risk) * float(primary_rr)) if side == "buy" else (float(entry) - float(risk) * float(primary_rr))
            return TieredDOLResult(
                target=Decimal(str(round(tgt, 4))),
                effective_rr=float(primary_rr),
                dol_tag="tier_rr",
                rejected_gate=None,
            )

        allow_ctx = ContextGateDecision(allowed=True, reason="ok", origin_ok=True, phase_ok=True, accum_ok=True)
        with (
            patch.object(tbd.liquidity_context, "select_tiered_clear_path_dol_target", side_effect=_fake_select_dol),
            patch.object(tbd, "evaluate_flow_context_gate", return_value=allow_ctx),
        ):
            rows_dol = tbd.replay_specialized_flow(
                dol_cfg, (df_t, df_s, df_m), 2, [0.12], df_t["datetime"].iloc[200]
            )

        self.assertGreater(len(rows_dol), 0)
        self.assertGreater(len(seen_dol_args), 0)
        sample_row = rows_dol[0]
        self.assertEqual(sample_row["out_flow"], "SKIP")
        self.assertTrue(pd.isna(sample_row["r_flow"]))
        self.assertTrue(pd.isna(sample_row["exit_flow"]))
        for rr in tc.RR_LEVELS:
            tag = str(rr).replace(".", "")
            if float(rr) > 1.65:
                self.assertEqual(sample_row[f"out_{tag}"], "SKIP")
                self.assertTrue(pd.isna(sample_row[f"r_{tag}"]))
            else:
                self.assertNotEqual(sample_row[f"out_{tag}"], "SKIP")
                self.assertTrue(np.isfinite(float(sample_row[f"r_{tag}"])))

        spec = tc.asset_spec(dol_cfg.symbol)
        spread_cost = float(spec["spread_cost"])
        matched_close = False
        for sd, ent_arg, rsk_arg, _ in seen_dol_args[:10]:
            self.assertGreater(rsk_arg, 0.0)
            matching_bars = df_t[
                np.isclose(
                    df_t["close"].to_numpy(float) + (spread_cost if sd == "buy" else 0.0),
                    ent_arg,
                    atol=1e-6,
                )
            ]
            if not matching_bars.empty:
                matched_close = True
                break
        self.assertTrue(matched_close)

        df_dol = pd.DataFrame(rows_dol)
        base_p = {
            "swing_left": 2,
            "displacement_mult": float(dol_cfg.displacement_mult),
            "max_penetration_atr": float(dol_cfg.max_penetration_atr),
            "min_wick_body_ratio": float(dol_cfg.min_wick_body_ratio),
            "eqh_tolerance_atr": 0.12,
        }
        m_at_flow, chosen_flow = tr.evaluate_specialized_flow(df_dol, dol_cfg, base_p, mid=None, tag="flow")
        self.assertEqual(m_at_flow["n"], 0)
        self.assertTrue(chosen_flow.empty)

        low_tag = str(min(tc.RR_LEVELS)).replace(".", "")
        m_at_low, chosen_low = tr.evaluate_specialized_flow(df_dol, dol_cfg, base_p, mid=None, tag=low_tag)
        self.assertGreater(len(chosen_low), 0)
        self.assertGreaterEqual(m_at_low["n"], 0)

    def test_ops06_x11_b12_nonblocking_disp_x7_late_session_b5_div_valid_and_signature_hash(self) -> None:
        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        t0 = pd.Timestamp("2026-12-10T10:00:00Z")

        x11_cfg = cfgs["X11"]
        df_sb = pd.DataFrame(
            [
                {
                    "swing_left": 2,
                    "entry_time": t0,
                    "exit_flow": t0 + pd.Timedelta(minutes=25),
                    "out_flow": "LOSS",
                    "r_flow": -1.0,
                    "zone_id": "silver_bullet:z1",
                    "sb_window_id": "20261210:london_sb",
                    "mss_ratio": 0.33,
                    "side": "buy",
                    "flow": "X11",
                },
                {
                    "swing_left": 2,
                    "entry_time": t0 + pd.Timedelta(minutes=15),
                    "exit_flow": t0 + pd.Timedelta(minutes=45),
                    "out_flow": "WIN",
                    "r_flow": 1.6,
                    "zone_id": "silver_bullet:z1",
                    "sb_window_id": "20261210:london_sb",
                    "mss_ratio": 0.58,
                    "side": "buy",
                    "flow": "X11",
                },
            ]
        )
        p_sb = {
            "swing_left": 2,
            "displacement_mult": 0.30,
            "max_penetration_atr": 1.0,
            "min_wick_body_ratio": 1.2,
            "eqh_tolerance_atr": 0.12,
        }
        ev_sb_low = tr.specialized_flow_events(df_sb, x11_cfg, {**p_sb, "displacement_mult": 0.30})
        self.assertEqual(len(ev_sb_low), 1)
        self.assertAlmostEqual(float(ev_sb_low.iloc[0]["mss_ratio"]), 0.33)

        ev_sb_high = tr.specialized_flow_events(df_sb, x11_cfg, {**p_sb, "displacement_mult": 0.45})
        self.assertEqual(len(ev_sb_high), 1)
        self.assertAlmostEqual(float(ev_sb_high.iloc[0]["mss_ratio"]), 0.58)

        b12_cfg = cfgs["B12"]
        df_ote = df_sb.drop(columns=["sb_window_id"]).assign(
            zone_id="ote_confluence:z_ote_1",
            flow="B12",
        )
        ev_ote_high = tr.specialized_flow_events(df_ote, b12_cfg, {**p_sb, "displacement_mult": 0.45})
        self.assertEqual(len(ev_ote_high), 1)
        self.assertAlmostEqual(float(ev_ote_high.iloc[0]["mss_ratio"]), 0.58)

        b5_cfg = cfgs["B5"]
        df_div = pd.DataFrame(
            [
                {
                    "swing_left": 3,
                    "entry_time": t0,
                    "exit_flow": t0 + pd.Timedelta(hours=1),
                    "out_flow": "LOSS",
                    "r_flow": -1.0,
                    "pen_atr": 0.30,
                    "wick_ratio": 1.6,
                    "wick_range": 0.45,
                    "pivot_rank": 0,
                    "div_valid": False,
                    "rsi_diff_abs": 0.5,
                    "side": "buy",
                    "flow": "B5",
                },
                {
                    "swing_left": 3,
                    "entry_time": t0,
                    "exit_flow": t0 + pd.Timedelta(hours=1),
                    "out_flow": "WIN",
                    "r_flow": 1.6,
                    "pen_atr": 0.32,
                    "wick_ratio": 1.6,
                    "wick_range": 0.45,
                    "pivot_rank": 1,
                    "div_valid": True,
                    "rsi_diff_abs": 4.2,
                    "side": "buy",
                    "flow": "B5",
                },
                {
                    "swing_left": 3,
                    "entry_time": t0 + pd.Timedelta(hours=2),
                    "exit_flow": t0 + pd.Timedelta(hours=3),
                    "out_flow": "LOSS",
                    "r_flow": -1.0,
                    "pen_atr": 0.25,
                    "wick_ratio": 1.5,
                    "wick_range": 0.42,
                    "pivot_rank": 0,
                    "div_valid": True,
                    "rsi_diff_abs": 2.5,
                    "side": "buy",
                    "flow": "B5",
                },
                {
                    "swing_left": 3,
                    "entry_time": t0 + pd.Timedelta(hours=2),
                    "exit_flow": t0 + pd.Timedelta(hours=3),
                    "out_flow": "WIN",
                    "r_flow": 1.6,
                    "pen_atr": 0.28,
                    "wick_ratio": 1.7,
                    "wick_range": 0.48,
                    "pivot_rank": 0,
                    "div_valid": True,
                    "rsi_diff_abs": 8.4,
                    "side": "sell",
                    "flow": "B5",
                },
            ]
        )
        p_div = {
            "swing_left": 3,
            "displacement_mult": 0.5,
            "max_penetration_atr": 0.90,
            "min_wick_body_ratio": 1.2,
            "eqh_tolerance_atr": 0.12,
        }
        ev_div = tr.specialized_flow_events(df_div, b5_cfg, p_div)
        self.assertEqual(len(ev_div), 2)
        self.assertEqual(int(ev_div.iloc[0]["pivot_rank"]), 1)
        self.assertTrue(bool(ev_div.iloc[0]["div_valid"]))
        self.assertEqual(str(ev_div.iloc[1]["side"]), "sell")

        df_t, df_s, df_m = _build_trending_frames()
        x7_cfg = replace(
            cfgs["X7"],
            trigger_tf="15min",
            setup_tf="1h",
            macro_tf="4h",
            london_ny_only=False,
            tp_mode="legacy_rr",
            min_opposing_htf_ob_room_r=None,
            late_session_start_utc=0,
            late_session_max_setup_e21_stretch_atr=1.5,
        )
        allow_ctx = ContextGateDecision(allowed=True, reason="ok", origin_ok=True, phase_ok=True, accum_ok=True)
        with (
            patch.object(tbd, "evaluate_flow_context_gate", return_value=allow_ctx),
            patch.object(tbd, "check_late_session_setup_e21_exhaustion", return_value=(False, None)) as mock_late_ok,
        ):
            rows_x7_ok = tbd.replay_specialized_flow(
                x7_cfg, (df_t, df_s, df_m), 2, [0.12], df_t["datetime"].iloc[150]
            )
            self.assertGreater(len(rows_x7_ok), 0)
            self.assertGreater(mock_late_ok.call_count, 0)

        with (
            patch.object(tbd, "evaluate_flow_context_gate", return_value=allow_ctx),
            patch.object(tbd, "check_late_session_setup_e21_exhaustion", return_value=(True, "exhausted")),
        ):
            rows_x7_blk = tbd.replay_specialized_flow(
                x7_cfg, (df_t, df_s, df_m), 2, [0.12], df_t["datetime"].iloc[150]
            )
            self.assertEqual(rows_x7_blk, [])

        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            t_st = ParquetOHLCVStore(str(td_p / "tune"))
            l_st = ParquetOHLCVStore(str(td_p / "live"))
            for tf_k, frame_k in (("15min", df_t), ("1h", df_s), ("4h", df_m)):
                t_st.save_frame(tf_k, "XAUUSDC", frame_k)

            with (
                patch.object(tbd, "DATASET_DIR", td_p / "ds"),
                patch.object(tbd, "OHLCV_DIR", td_p / "ohlcv"),
                patch.object(tbd, "flow_meta_path", side_effect=lambda fid: td_p / "ds" / f"FLOW_{fid}_meta.json"),
                patch.object(tbd, "flow_dataset_path", side_effect=lambda fid: td_p / "ds" / f"FLOW_{fid}_signals.parquet"),
            ):
                (td_p / "ds").mkdir(parents=True, exist_ok=True)
                cfg_v1 = replace(x7_cfg, late_session_max_setup_e21_stretch_atr=1.50)
                tbd.build_specialized_flow(cfg_v1, [2], [0.12], 14, False, t_st, l_st)
                meta_v1 = json.loads((td_p / "ds" / "FLOW_X7_meta.json").read_text(encoding="utf-8"))

                cfg_v2 = replace(x7_cfg, late_session_max_setup_e21_stretch_atr=1.15)
                tbd.build_specialized_flow(cfg_v2, [2], [0.12], 14, False, t_st, l_st)
                meta_v2 = json.loads((td_p / "ds" / "FLOW_X7_meta.json").read_text(encoding="utf-8"))

                self.assertIn("strategy_config_hash", meta_v1["signature"])
                self.assertNotEqual(
                    meta_v1["signature"]["strategy_config_hash"],
                    meta_v2["signature"]["strategy_config_hash"],
                )
                self.assertEqual(meta_v2["mode"], "full")

    def test_ops07_simulate_trade_modern_lifecycle_partial_extend_defensive_lock_and_symmetry(self) -> None:
        entry_idx = 20
        opens_b = np.linspace(3470.0, 3500.0, 21)
        closes_b = opens_b + 1.4
        highs_b = closes_b + 0.3
        lows_b = opens_b - 0.2
        closes_b[-1] = 3500.0
        highs_b[-1] = 3500.5
        lows_b[-1] = 3499.5

        post_o = np.array([3500.0, 3507.0, 3512.0, 3515.0, 3521.0, 3530.0])
        post_c = np.array([3507.0, 3512.0, 3515.0, 3521.0, 3530.0, 3542.0])
        post_h = np.array([3507.2, 3512.5, 3515.4, 3521.5, 3531.0, 3545.0])
        post_l = np.array([3499.8, 3506.8, 3511.8, 3514.5, 3520.5, 3529.5])

        o_all = np.concatenate([opens_b, post_o])
        c_all = np.concatenate([closes_b, post_c])
        h_all = np.concatenate([highs_b, post_h])
        l_all = np.concatenate([lows_b, post_l])

        res_ext = tc.simulate_trade(
            h_all,
            l_all,
            c_all,
            entry_idx,
            "buy",
            3500.0,
            10.0,
            1.6,
            "XAUUSDc",
            opens=o_all,
        )
        self.assertEqual(res_ext["outcome"], "WIN")
        self.assertIn(EVENT_BE_ARMED, res_ext["lifecycle_events"])
        self.assertIn(EVENT_PARTIAL_CLOSE, res_ext["lifecycle_events"])
        self.assertIn(EVENT_TP_EXTEND, res_ext["lifecycle_events"])
        self.assertIn(EVENT_EXIT_TP, res_ext["lifecycle_events"])
        self.assertGreater(float(res_ext["r"]), 1.6)
        validate_event_sequence(res_ext["lifecycle_events"])

        res_def = tc.simulate_trade(
            np.concatenate([highs_b, np.array([3507.2, 3512.5, 3514.8, 3510.0])]),
            np.concatenate([lows_b, np.array([3499.8, 3506.8, 3511.5, 3501.0])]),
            np.concatenate([closes_b, np.array([3507.0, 3512.0, 3514.2, 3502.0])]),
            entry_idx,
            "buy",
            3500.0,
            10.0,
            1.6,
            "XAUUSDc",
            opens=np.concatenate([opens_b, np.array([3500.0, 3507.0, 3512.0, 3514.2])]),
            opposing_levels=[3516.8],
        )
        self.assertEqual(res_def["outcome"], "WIN")
        self.assertEqual(res_def["lifecycle_outcome"], "TRAIL")
        self.assertIn(EVENT_DEFENSIVE_LOCK, res_def["lifecycle_events"])
        self.assertIn(EVENT_EXIT_SL, res_def["lifecycle_events"])
        self.assertGreater(float(res_def["r"]), 0.3)
        validate_event_sequence(res_def["lifecycle_events"])

        mirror = 7000.0
        o_sell = mirror - o_all
        c_sell = mirror - c_all
        h_sell = mirror - l_all
        l_sell = mirror - h_all
        res_sell_ext = tc.simulate_trade(
            h_sell,
            l_sell,
            c_sell,
            entry_idx,
            "sell",
            3500.0,
            10.0,
            1.6,
            "XAUUSDc",
            opens=o_sell,
        )
        self.assertEqual(res_sell_ext["outcome"], "WIN")
        self.assertIn(EVENT_PARTIAL_CLOSE, res_sell_ext["lifecycle_events"])
        self.assertIn(EVENT_TP_EXTEND, res_sell_ext["lifecycle_events"])
        self.assertAlmostEqual(float(res_sell_ext["r"]), float(res_ext["r"]), places=4)

    def test_smc_f03_f10_parity_drift_audit_param_changes_migration_and_cooldown_boundaries(self) -> None:
        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        b10_dict = asdict(replace(cfgs["B10"], min_opposing_htf_ob_room_r=1.0, same_side_sl_cooldown_hours=6.0))
        b6_dict = asdict(replace(cfgs["B6"], failed_pool_cooldown_hours=8.0))

        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td) / "data"
            (data_dir / "tuning").mkdir(parents=True, exist_ok=True)
            pc_file = data_dir / "tuning" / "param_changes.jsonl"
            pc_file.write_text(
                json.dumps(
                    {
                        "logged_at": "2026-12-24T12:00:00+00:00",
                        "flow": "B10",
                        "symbol": "BTCUSDc",
                        "param": "min_opposing_htf_ob_room_r",
                        "old": None,
                        "new": 1.0,
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            ev_loaded = pda._load_provable_timeframe_evidence(
                data_dir,
                pda.get_flow_catalog_descriptors(ROOT),
                _ts_msc("2026-12-23T00:00:00+00:00"),
            )
            self.assertIn("B10", ev_loaded["config_migrations"])
            self.assertEqual(
                ev_loaded["config_migrations"]["B10"][0]["changed_keys"],
                ["min_opposing_htf_ob_room_r"],
            )

            manifest_payload = {
                "generated_at_utc": "2026-12-26T00:00:00+00:00",
                "start_utc": "2026-12-23T00:00:00+00:00",
                "end_utc": "2026-12-26T00:00:00+00:00",
                "config_snapshot": {
                    "experimental_flows": {
                        "B10": b10_dict,
                        "B6": b6_dict,
                    }
                },
                "flows": {},
                "trades": [],
            }
            db_trade_b10 = {
                "record_type": "CLOSED",
                "db_file": "data/btc_b10_paper_trading.sqlite3",
                "position_id": "POS_B10_PRE_MIG",
                "flow_id": "B10",
                "origin": "auto_b10",
                "symbol": "BTCUSDc",
                "side": "buy",
                "volume": 0.02,
                "entry": 95000.0,
                "initial_sl": 94300.0,
                "final_sl": 94300.0,
                "initial_tp": 96200.0,
                "final_tp": 96200.0,
                "exit_px": 94300.0,
                "opened_at_msc": _ts_msc("2026-12-24T08:00:00+00:00"),
                "opened_utc": "2026-12-24T08:00:00+00:00",
                "closed_at_msc": _ts_msc("2026-12-24T09:30:00+00:00"),
                "closed_utc": "2026-12-24T09:30:00+00:00",
                "pnl": -14.0,
                "outcome": "SL",
            }
            report = pda.classify_parity_drift(
                manifest_payload,
                [db_trade_b10],
                root_dir=ROOT,
                data_dir=data_dir,
            )
            self.assertEqual(report["summary"]["counts"]["LOGIC_PARITY_ALERT"], 0)
            self.assertEqual(report["status"], "PASS")
            self.assertEqual(report["items"][0]["sub_category"], "DB_ONLY_CONFIG_MIGRATED")

            start_msc = _ts_msc("2026-12-23T00:00:00+00:00")
            bt_b10_boundary = {
                "flow_id": "B10",
                "symbol": "BTCUSDc",
                "side": "sell",
                "entry_msc": start_msc + int(5.0 * 3_600_000),
            }
            reasons_b10_bound = pda._detect_bt_only_gate_reasons(
                bt_b10_boundary,
                flow_db_history=[],
                flow_prior_bt_trades=[],
                carry_busy_map={},
                news_windows=[],
                tick_gaps_by_sym={},
                start_msc=start_msc,
                manifest_payload=manifest_payload,
            )
            self.assertTrue(
                any("window_start_same_side_sl_cooldown_boundary_6h" in r for r in reasons_b10_bound)
            )

            bt_b6_boundary = {
                "flow_id": "B6",
                "symbol": "BTCUSDc",
                "side": "buy",
                "entry_msc": start_msc + int(7.5 * 3_600_000),
            }
            reasons_b6_bound = pda._detect_bt_only_gate_reasons(
                bt_b6_boundary,
                flow_db_history=[],
                flow_prior_bt_trades=[],
                carry_busy_map={},
                news_windows=[],
                tick_gaps_by_sym={},
                start_msc=start_msc,
                manifest_payload=manifest_payload,
            )
            self.assertTrue(
                any("window_start_failed_pool_cooldown_boundary_8h" in r for r in reasons_b6_bound)
            )

            bt_b6_outside = {
                "flow_id": "B6",
                "symbol": "BTCUSDc",
                "side": "buy",
                "entry_msc": start_msc + int(9.0 * 3_600_000),
            }
            reasons_b6_out = pda._detect_bt_only_gate_reasons(
                bt_b6_outside,
                flow_db_history=[],
                flow_prior_bt_trades=[],
                carry_busy_map={},
                news_windows=[],
                tick_gaps_by_sym={},
                start_msc=start_msc,
                manifest_payload=manifest_payload,
            )
            self.assertFalse(
                any("window_start_failed_pool_cooldown_boundary" in r for r in reasons_b6_out)
            )

    def test_ops04_ops08_ops10_ops11_agent_bus_and_boss_ops_sanitization(self) -> None:
        now_utc = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)
        roster_stub = {
            "X1": {"symbol": "XAUUSDc", "tfs": "5min/1h/4h", "role": "smc_poi_stack"},
            "X6": {"symbol": "XAUUSDc", "tfs": "5min/45min/4h", "role": "key_liquidity_sfp"},
            "B5": {"symbol": "BTCUSDc", "tfs": "15min/1h/4h", "role": "swing_sweep_div"},
        }
        contaminated_monthly = {
            "generated_at_utc": (now_utc - timedelta(days=5)).isoformat(),
            "flags": [
                "SHIELD_OVERFILTER_CHECK — XAUUSDc (-110.90R, cứu 5 SL < bỏ lỡ 73 Win)",
                "TRAP_TEST_LEAK — BTCUSDc",
                "CLEAN_MONTHLY_NOTE — EURUSDc",
            ],
            "antitrap_shield_by_symbol": {
                "XAUUSDc": {
                    "blocked": 78,
                    "by_trap": {"weak_doji_vs_impulse": 7, "TRAP_TEST": 71},
                }
            },
        }
        cleaned_flags = agent_bus._sanitize_monthly_flags(
            contaminated_monthly,
            ts=now_utc,
            roster=roster_stub,
            entries=[],
            changes=[],
            ledger_rows=[],
        )
        self.assertEqual(cleaned_flags, ["CLEAN_MONTHLY_NOTE — EURUSDc"])

        stale_monthly = {
            "generated_at_utc": (now_utc - timedelta(days=40)).isoformat(),
            "flags": ["CLEAN_MONTHLY_NOTE — EURUSDc"],
        }
        self.assertEqual(
            agent_bus._sanitize_monthly_flags(
                stale_monthly,
                ts=now_utc,
                roster=roster_stub,
                entries=[],
                changes=[],
                ledger_rows=[],
            ),
            [],
        )

        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            paths = agent_bus.BusPaths(ws)
            (ws / "data" / "tuning" / "datasets").mkdir(parents=True, exist_ok=True)
            (ws / "data" / "ohlcv" / "5min" / "XAUUSDC").mkdir(parents=True, exist_ok=True)

            t_sig_open = pd.Timestamp("2026-12-27T10:00:00Z")
            idx_5m = pd.date_range("2026-12-27T09:50:00Z", periods=10, freq="5min", tz="UTC")
            hi_5m = np.full(len(idx_5m), 3602.0)
            lo_5m = np.full(len(idx_5m), 3598.0)
            lo_5m[3] = 3585.0
            hi_5m[4] = 3630.0
            df_5m = pd.DataFrame({"datetime": idx_5m, "open": 3600.0, "high": hi_5m, "low": lo_5m, "close": 3600.0})
            df_5m.to_parquet(ws / "data" / "ohlcv" / "5min" / "XAUUSDC" / "data.parquet", index=False)

            j_rows = [
                {
                    "logged_at": "2026-12-27T10:05:01+00:00",
                    "bar_time": t_sig_open.isoformat(),
                    "event": "blocked",
                    "symbol": "XAUUSDc",
                    "flow": "X1",
                    "gate": "antitrap_shield",
                    "trap_code": "TRAP_TEST",
                    "side": "buy",
                    "entry": 3600.0,
                    "stop": 3590.0,
                },
                {
                    "logged_at": "2026-12-27T10:05:02+00:00",
                    "bar_time": t_sig_open.isoformat(),
                    "event": "blocked",
                    "symbol": "XAUUSDc",
                    "flow": "X1",
                    "gate": "quote_freshness",
                    "side": "buy",
                    "entry": 3600.0,
                    "stop": 3590.0,
                },
                {
                    "logged_at": "2026-12-27T10:05:09+00:00",
                    "bar_time": t_sig_open.isoformat(),
                    "event": "blocked",
                    "symbol": "XAUUSDc",
                    "flow": "X1",
                    "gate": "quote_freshness",
                    "side": "buy",
                    "entry": 3600.0,
                    "stop": 3590.0,
                },
            ]
            paths.live_journal.write_text("\n".join(json.dumps(r) for r in j_rows) + "\n", encoding="utf-8")

            cf_stats = agent_bus._load_gate_counterfactuals(
                paths,
                now_utc,
                roster=roster_stub,
                current_configs={"X1": {"trigger_tf": "5min", "primary_rr": 1.6}},
            )
            self.assertIn("X1", cf_stats)
            self.assertEqual(len(cf_stats["X1"]), 1)
            g_stat = cf_stats["X1"][0]
            self.assertEqual(g_stat["gate"], "quote_freshness")
            self.assertEqual(g_stat["n"], 1)
            self.assertEqual(g_stat["saved_sl"], 1)
            self.assertEqual(g_stat["clipped_win"], 0)

            t_ds = pd.Timestamp("2026-12-26T08:00:00Z")
            df_x6_ds = pd.DataFrame(
                [
                    {
                        "swing_left": 2,
                        "tol": 0.12,
                        "pool_score": 3.5,
                        "pen_atr": 0.30,
                        "wick_ratio": 1.6,
                        "wick_range": 0.45,
                        "entry_time": t_ds,
                        "exit_flow": t_ds + pd.Timedelta(hours=2),
                        "out_flow": "WIN",
                        "r_flow": 1.6,
                        "session": "europe",
                        "side": "buy",
                    },
                    {
                        "swing_left": 2,
                        "tol": 0.12,
                        "pool_score": 3.4,
                        "pen_atr": 0.35,
                        "wick_ratio": 1.5,
                        "wick_range": 0.40,
                        "entry_time": t_ds + pd.Timedelta(minutes=30),
                        "exit_flow": t_ds + pd.Timedelta(hours=2),
                        "out_flow": "WIN",
                        "r_flow": 1.6,
                        "session": "europe",
                        "side": "buy",
                    },
                    {
                        "swing_left": 2,
                        "tol": 0.12,
                        "pool_score": 1.2,
                        "pen_atr": 0.30,
                        "wick_ratio": 1.6,
                        "wick_range": 0.45,
                        "entry_time": t_ds + pd.Timedelta(hours=4),
                        "exit_flow": t_ds + pd.Timedelta(hours=5),
                        "out_flow": "LOSS",
                        "r_flow": -1.0,
                        "session": "us",
                        "side": "buy",
                    },
                    {
                        "swing_left": 2,
                        "tol": 0.12,
                        "pool_score": 3.8,
                        "pen_atr": 1.25,
                        "wick_ratio": 1.6,
                        "wick_range": 0.45,
                        "entry_time": t_ds + pd.Timedelta(hours=6),
                        "exit_flow": t_ds + pd.Timedelta(hours=7),
                        "out_flow": "LOSS",
                        "r_flow": -1.0,
                        "session": "us",
                        "side": "buy",
                    },
                ]
            )
            df_x6_ds.to_parquet(paths.datasets / "FLOW_X6_signals.parquet", index=False)
            (paths.datasets / "FLOW_X6_meta.json").write_text(
                json.dumps({"poi_kind": "key_liquidity_sfp", "bars_trigger_window": 400, "rows": 4, "live_params": {"swing_left": 2}}),
                encoding="utf-8",
            )
            ds_analytics = agent_bus._load_dataset_analytics(
                paths,
                {"X6": roster_stub["X6"]},
                current_configs={
                    "X6": {
                        "poi_kind": "key_liquidity_sfp",
                        "swing_left": 2,
                        "eqh_tolerance_atr": 0.12,
                        "min_pool_score": 3.0,
                        "min_penetration_atr": 0.04,
                        "max_penetration_atr": 0.85,
                        "min_wick_body_ratio": 1.25,
                    }
                },
            )
            self.assertEqual(ds_analytics["X6"]["by_session"], {"europe": {"n": 1, "exp": 1.6, "sum_r": 1.6}})

            boss_j = ws / "data" / "boss_reviews.jsonl"
            boss_records = [
                {
                    "status": "ok",
                    "reviewed_at": (now_utc - timedelta(hours=4)).isoformat(),
                    "flow_id": "WATCH(X1)",
                    "origin_flow_id": "X1",
                    "signal_id": "WATCH:FAKE_POS_1",
                    "symbol": "XAUUSDc",
                    "review": {"decision": "WAIT_SETUP", "total_score": 66.0, "archetype": "OB_RETEST"},
                },
                {
                    "status": "ok",
                    "reviewed_at": (now_utc - timedelta(hours=3)).isoformat(),
                    "flow_id": "MANUAL(B5)",
                    "signal_id": "MANUAL:FAKE_POS_2",
                    "symbol": "BTCUSDc",
                    "review": {"decision": "NO_SETUP", "total_score": 45.0, "archetype": "SWEEP"},
                },
                {
                    "status": "ok",
                    "reviewed_at": (now_utc - timedelta(hours=2)).isoformat(),
                    "flow_id": "REPLAY:X6",
                    "signal_id": "REPLAY:FAKE_POS_3",
                    "symbol": "XAUUSDc",
                    "review": {"decision": "ENTER_NOW", "total_score": 81.0, "archetype": "SFP"},
                },
            ]
            boss_j.write_text("\n".join(json.dumps(r) for r in boss_records) + "\n", encoding="utf-8")
            boss_res = boss_ops.audit_boss_operations(days=7, root_dir=ws)
            self.assertTrue(boss_res["ok"])
            boss_by_flow = boss_res["veto_counterfactual"]["by_flow"]
            self.assertIn("X1", boss_by_flow)
            self.assertIn("B5", boss_by_flow)
            self.assertIn("X6", boss_by_flow)
            self.assertNotIn("WATCH(X1)", boss_by_flow)
            self.assertNotIn("MANUAL(B5)", boss_by_flow)
            self.assertNotIn("REPLAY:X6", boss_by_flow)

    def test_ops09_ops12_ops13_quant_tools_and_purge_old_data(self) -> None:
        ssot_ids = entry_autopsy_mod._load_ssot_flow_ids(ROOT)
        self.assertEqual(len(ssot_ids), 34)
        for must_fid in ("X9", "X10", "X11", "B8", "B9", "B10", "B11", "B12", "O3", "G4"):
            self.assertIn(must_fid, ssot_ids)
        for must_tf in ("45min", "2h", "1d"):
            self.assertIn(must_tf, entry_autopsy_mod.ALL_AUTOPSY_TFS)

        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            self.assertEqual(
                Path(pod._resolve_anchored_path("reports", td_p)),
                (td_p / "reports").resolve(),
            )

            rep_dir = td_p / "reports"
            rep_dir.mkdir(parents=True, exist_ok=True)
            old_tune = rep_dir / "tuning_report_2025-01-15.md"
            latest_tune = rep_dir / "tuning_report_latest.md"
            prot_tune = rep_dir / "tuning_report_2025-02-01.md"
            for fp in (old_tune, latest_tune, prot_tune):
                fp.write_text("report", encoding="utf-8")
            old_epoch = (datetime.now(timezone.utc) - timedelta(days=90)).timestamp()
            for fp in (old_tune, latest_tune, prot_tune):
                os.utime(fp, (old_epoch, old_epoch))

            deleted_cnt, _ = pod.purge_old_reports(
                reports_dir=str(rep_dir),
                days=30,
                dry_run=False,
                root_dir=td_p,
                protected_artifacts={prot_tune.resolve()},
            )
            self.assertEqual(deleted_cnt, 1)
            self.assertFalse(old_tune.exists())
            self.assertTrue(latest_tune.exists())
            self.assertTrue(prot_tune.exists())

            def _make_manifest(path: Path, start_utc: str, trades: list[dict]) -> None:
                path.write_text(
                    json.dumps(
                        {
                            "start_utc": start_utc,
                            "end_utc": "2026-12-20T00:00:00+00:00",
                            "trades": trades,
                        }
                    ),
                    encoding="utf-8",
                )

            tp_days = {1, 2, 3, 4, 7, 10}
            base_trades = [
                {
                    "flow_id": "X1",
                    "symbol": "XAUUSDc",
                    "side": "buy",
                    "entry_utc": f"2026-12-{d:02d}T10:00:00+00:00",
                    "exit_utc": f"2026-12-{d:02d}T12:00:00+00:00",
                    "outcome": "TP" if d in tp_days else "SL",
                    "r_mult": 1.6 if d in tp_days else -1.0,
                    "tick_exact": True,
                }
                for d in range(1, 15)
            ]
            drop_sl_entries = {
                "2026-12-05T10:00:00+00:00",
                "2026-12-11T10:00:00+00:00",
                "2026-12-13T10:00:00+00:00",
                "2026-12-14T10:00:00+00:00",
            }
            cand_trades = [t for t in base_trades if t["entry_utc"] not in drop_sl_entries]
            m_base = td_p / "base_manifest.json"
            m_cand_pass = td_p / "cand_pass_manifest.json"
            m_cand_bad_start = td_p / "cand_bad_start_manifest.json"
            _make_manifest(m_base, "2026-12-01T00:00:00+00:00", base_trades)
            _make_manifest(m_cand_pass, "2026-12-01T00:00:00+00:00", cand_trades)
            _make_manifest(m_cand_bad_start, "2026-12-02T00:00:00+00:00", cand_trades)

            buf_ok = io.StringIO()
            with (
                patch.object(sys, "argv", ["ab_compare_manifests.py", "--baseline", str(m_base), "--candidate", str(m_cand_pass), "--strict"]),
                patch("sys.stdout", buf_ok),
            ):
                rc_ok = ab_compare_mod.main()
            self.assertEqual(rc_ok, 0)
            self.assertIn("[6] Window start_utc Match      : PASS", buf_ok.getvalue())

            buf_fail = io.StringIO()
            with (
                patch.object(sys, "argv", ["ab_compare_manifests.py", "--baseline", str(m_base), "--candidate", str(m_cand_bad_start), "--strict"]),
                patch("sys.stdout", buf_fail),
            ):
                rc_fail_strict = ab_compare_mod.main()
            self.assertEqual(rc_fail_strict, 2)
            self.assertIn("[6] Window start_utc Match      : FAIL", buf_fail.getvalue())

            with (
                patch.object(sys, "argv", ["ab_compare_manifests.py", "--baseline", str(m_base), "--candidate", str(m_cand_bad_start)]),
                patch("sys.stdout", io.StringIO()),
            ):
                rc_non_strict = ab_compare_mod.main()
            self.assertEqual(rc_non_strict, 0)


if __name__ == "__main__":
    unittest.main()
