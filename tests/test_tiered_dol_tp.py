from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from app import liquidity_context
from app.configs.env_settings import Settings
from app.configs.risk_profiles import get_risk_profile
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowConfig,
    ExperimentalFlowManager,
    ExperimentalFlowRunner,
)
from app.market_data import MT5MarketDataService
from app.paper_api import ExperimentalFlowConfigRequest
from app.paper_store import PaperStore
from app.paper_trading import Quote
from app.smc_strategy import LiquidityPool, SMCZone
import scripts.backtest_live_parity as blp
from tools.radartrading_ops.safe_patch import _validate_and_draft_experimental_config
from tests.flow_test_support import create_isolated_experimental_flow_manager


def _make_bars(
    start_iso: str,
    freq: str,
    closes: list[float],
    *,
    half_range: float = 2.0,
    highs: list[float] | None = None,
    lows: list[float] | None = None,
    opens: list[float] | None = None,
) -> pd.DataFrame:
    ts = pd.date_range(start_iso, periods=len(closes), freq=freq, tz="UTC")
    o_vals = opens if opens is not None else [c - 0.2 for c in closes]
    h_vals = highs if highs is not None else [max(o, c) + half_range for o, c in zip(o_vals, closes)]
    l_vals = lows if lows is not None else [min(o, c) - half_range for o, c in zip(o_vals, closes)]
    return pd.DataFrame(
        {
            "datetime": ts,
            "open": o_vals,
            "high": h_vals,
            "low": l_vals,
            "close": closes,
            "volume": [100.0] * len(closes),
        }
    )


def _make_4h_with_bearish_ob(center: float = 3000.0, ob_low: float = 3011.0, ob_high: float = 3016.0, broken: bool = False) -> pd.DataFrame:
    n = 34
    closes = [center + 20.0] * n
    opens = [center + 19.5] * n
    highs = [center + 22.0] * n
    lows = [center + 18.0] * n
    lows[20] = center + 12.0
    closes[20] = center + 13.0
    opens[22] = center + 15.0
    closes[22] = center + 24.0
    highs[22] = center + 25.0
    opens[25] = ob_low
    closes[25] = ob_high - 0.5
    lows[25] = ob_low
    highs[25] = ob_high
    opens[26] = ob_high - 0.5
    closes[26] = center + 3.0
    highs[26] = ob_high - 0.2
    lows[26] = center + 1.0
    opens[27] = center + 3.0
    closes[27] = center - 4.0
    highs[27] = center + 4.0
    lows[27] = center - 6.0
    for k in range(28, n):
        opens[k] = center - 1.0
        closes[k] = (ob_high + 3.0) if (broken and k == 30) else (center + 0.5)
        highs[k] = (ob_high + 4.0) if k == 30 else (center + 2.0)
        lows[k] = center - 2.0
    return _make_bars("2026-11-01 00:00", "4h", closes, opens=opens, highs=highs, lows=lows)


class TestTieredClearPathDOLTP(unittest.TestCase):
    def setUp(self) -> None:
        self.params = liquidity_context.TieredDOLParams(
            min_effective_rr=1.22,
            max_dol_rr_cap=1.90,
            outward_extra_rr=0.28,
            dol_front_run_atr=0.11,
            wall_front_pad_atr=0.15,
            inward_min_score=2.50,
            outward_min_score=2.00,
            hard_wall_min_rr=0.85,
            block_on_4h_ob_wall=True,
        )

    def test_buy_sell_exact_mirror_symmetry(self) -> None:
        pivot = 3000.0
        trig_buy = _make_bars("2026-11-15 08:00", "15min", [2998.0 + 0.05 * i for i in range(40)], half_range=2.0)
        trig_sell = _make_bars(
            "2026-11-15 08:00",
            "15min",
            [2.0 * pivot - float(x) for x in trig_buy["close"]],
            opens=[2.0 * pivot - float(x) for x in trig_buy["open"]],
            highs=[2.0 * pivot - float(x) for x in trig_buy["low"]],
            lows=[2.0 * pivot - float(x) for x in trig_buy["high"]],
        )
        pool_buy = [
            LiquidityPool(
                kind="pdh",
                price=3018.5,
                side="sell",
                formed_at=pd.Timestamp("2026-11-14 00:00", tz="UTC"),
                touch_count=2,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="PDH",
                score=3.20,
            )
        ]
        pool_sell = [
            LiquidityPool(
                kind="pdl",
                price=2.0 * pivot - 3018.5,
                side="buy",
                formed_at=pd.Timestamp("2026-11-14 00:00", tz="UTC"),
                touch_count=2,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="PDL",
                score=3.20,
            )
        ]
        res_b = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="ema_pullback",
            side="buy",
            entry=3000.0,
            risk=12.0,
            primary_rr=1.50,
            trig_df=trig_buy,
            setup_df=None,
            active_pools=pool_buy,
            cur_atr=5.0,
            tp_floor_px=12.0,
            tp_ceiling_px=28.0,
            params=self.params,
        )
        res_s = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="ema_pullback",
            side="sell",
            entry=3000.0,
            risk=12.0,
            primary_rr=1.50,
            trig_df=trig_sell,
            setup_df=None,
            active_pools=pool_sell,
            cur_atr=5.0,
            tp_floor_px=12.0,
            tp_ceiling_px=28.0,
            params=self.params,
        )
        self.assertIsNotNone(res_b.target)
        self.assertIsNotNone(res_s.target)
        self.assertIsNone(res_b.rejected_gate)
        self.assertIsNone(res_s.rejected_gate)
        dist_b = float(res_b.target) - 3000.0
        dist_s = 3000.0 - float(res_s.target)
        self.assertAlmostEqual(dist_b, dist_s, places=5)
        self.assertAlmostEqual(res_b.effective_rr, res_s.effective_rr, places=5)

    def test_inward_front_run_accepts_major_pool_and_ignores_minor_trigger_ripple(self) -> None:
        trig = _make_bars("2026-11-15 08:00", "15min", [2999.0] * 30, half_range=1.5)
        weak_pool = [
            LiquidityPool(
                kind="ltf_swing",
                price=3016.5,
                side="sell",
                formed_at=pd.Timestamp("2026-11-15 09:00", tz="UTC"),
                touch_count=1,
                tolerance=0.0,
                priority=3,
                tier="internal",
                name="5m Minor High",
                score=1.85,
            )
        ]
        res_weak = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="ema_pullback",
            side="buy",
            entry=3000.0,
            risk=12.0,
            primary_rr=1.60,
            trig_df=trig,
            setup_df=None,
            active_pools=weak_pool,
            cur_atr=4.0,
            tp_floor_px=14.0,
            tp_ceiling_px=28.0,
            params=self.params,
        )
        self.assertEqual(res_weak.dol_tag, "open_void_ref")
        self.assertAlmostEqual(float(res_weak.target), 3000.0 + 12.0 * 1.60, places=2)

        strong_pool = [
            LiquidityPool(
                kind="eqh",
                price=3017.0,
                side="sell",
                formed_at=pd.Timestamp("2026-11-15 06:00", tz="UTC"),
                touch_count=3,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="1H EQH",
                score=3.10,
            )
        ]
        res_strong = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="ema_pullback",
            side="buy",
            entry=3000.0,
            risk=12.0,
            primary_rr=1.60,
            trig_df=trig,
            setup_df=None,
            active_pools=strong_pool,
            cur_atr=4.0,
            tp_floor_px=14.0,
            tp_ceiling_px=28.0,
            params=self.params,
        )
        rp = get_risk_profile("XAUUSDc")
        exp_tp = 3017.0 - (float(rp.spread_cost) + float(rp.slippage_cost) + 0.11 * 4.0)
        self.assertEqual(res_strong.dol_tag, "eqh")
        self.assertAlmostEqual(float(res_strong.target), round(exp_tp, 2), places=2)
        self.assertGreaterEqual(res_strong.effective_rr, 1.22)

    def test_outward_snap_overcomes_mid_air_float_and_excludes_already_swept_pool(self) -> None:
        closes = [2999.0] * 30
        highs = [3000.5] * 29 + [3020.2]
        lows = [2997.5] * 30
        trig = _make_bars("2026-11-15 08:00", "15min", closes, highs=highs, lows=lows)
        pools = [
            LiquidityPool(
                kind="london_high",
                price=3020.0,
                side="sell",
                formed_at=pd.Timestamp("2026-11-15 07:00", tz="UTC"),
                touch_count=1,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="Swept London High",
                score=3.10,
            ),
            LiquidityPool(
                kind="ny_high",
                price=3021.8,
                side="sell",
                formed_at=pd.Timestamp("2026-11-14 20:00", tz="UTC"),
                touch_count=1,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="Intact NY High",
                score=3.10,
            ),
        ]
        res = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="liq_breakout",
            side="buy",
            entry=3000.0,
            risk=13.0,
            primary_rr=1.35,
            trig_df=trig,
            setup_df=None,
            active_pools=pools,
            cur_atr=4.0,
            tp_floor_px=13.5,
            tp_ceiling_px=18.0,
            params=self.params,
        )
        rp = get_risk_profile("XAUUSDc")
        exp_tp = 3021.8 - (float(rp.spread_cost) + float(rp.slippage_cost) + 0.11 * 4.0)
        self.assertEqual(res.dol_tag, "ny_high")
        self.assertAlmostEqual(float(res.target), round(exp_tp, 2), places=2)
        self.assertGreater(float(res.target) - 3000.0, 18.0)
        self.assertLessEqual(float(res.target) - 3000.0, 18.0 * 1.25)

    def test_hard_macro_wall_and_unbroken_4h_ob_gates_and_wick_vs_body_semantics(self) -> None:
        trig = _make_bars("2026-11-15 08:00", "15min", [2999.5] * 30, half_range=1.5)
        pmh_close = [
            LiquidityPool(
                kind="pmh",
                price=3010.0,
                side="sell",
                formed_at=pd.Timestamp("2026-10-20 00:00", tz="UTC"),
                touch_count=1,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="PMH",
                score=3.40,
            )
        ]
        res_pmh = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="liq_breakout",
            side="buy",
            entry=3000.0,
            risk=14.0,
            primary_rr=1.40,
            trig_df=trig,
            setup_df=None,
            active_pools=pmh_close,
            cur_atr=4.0,
            tp_floor_px=14.0,
            tp_ceiling_px=30.0,
            params=self.params,
        )
        self.assertIsNone(res_pmh.target)
        self.assertEqual(res_pmh.rejected_gate, "blocked_by_macro_pmh")

        h4_wick_only = _make_4h_with_bearish_ob(center=3000.0, ob_low=3010.0, ob_high=3016.0, broken=False)
        res_ob_block = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="ema_pullback",
            side="buy",
            entry=3000.0,
            risk=14.0,
            primary_rr=1.40,
            trig_df=trig,
            setup_df=None,
            htf_4h_df=h4_wick_only,
            active_pools=[],
            cur_atr=4.0,
            tp_floor_px=14.0,
            tp_ceiling_px=30.0,
            params=self.params,
        )
        self.assertIsNone(res_ob_block.target)
        self.assertEqual(res_ob_block.rejected_gate, "blocked_by_opposing_4h_ob")

        res_ob_exempt = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="v_reversal_breakout",
            side="buy",
            entry=3000.0,
            risk=14.0,
            primary_rr=1.40,
            trig_df=trig,
            setup_df=None,
            htf_4h_df=h4_wick_only,
            active_pools=[],
            cur_atr=4.0,
            tp_floor_px=14.0,
            tp_ceiling_px=30.0,
            params=self.params,
        )
        self.assertIsNotNone(res_ob_exempt.target)
        self.assertIsNone(res_ob_exempt.rejected_gate)

        h4_body_broken = _make_4h_with_bearish_ob(center=3000.0, ob_low=3010.0, ob_high=3016.0, broken=True)
        res_ob_broken = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="ema_pullback",
            side="buy",
            entry=3000.0,
            risk=14.0,
            primary_rr=1.40,
            trig_df=trig,
            setup_df=None,
            htf_4h_df=h4_body_broken,
            active_pools=[],
            cur_atr=4.0,
            tp_floor_px=14.0,
            tp_ceiling_px=30.0,
            params=self.params,
        )
        self.assertIsNotNone(res_ob_broken.target)
        self.assertEqual(res_ob_broken.dol_tag, "open_void_ref")

    def test_independent_rr_gate_rejects_after_tick_snap_and_caps_beyond_major_barrier(self) -> None:
        trig = _make_bars("2026-11-15 08:00", "15min", [2999.5] * 30, half_range=1.5)
        pdh_barrier = [
            LiquidityPool(
                kind="pdh",
                price=3019.0,
                side="sell",
                formed_at=pd.Timestamp("2026-11-14 00:00", tz="UTC"),
                touch_count=2,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="PDH",
                score=3.20,
            ),
            LiquidityPool(
                kind="pwh",
                price=3023.0,
                side="sell",
                formed_at=pd.Timestamp("2026-11-10 00:00", tz="UTC"),
                touch_count=2,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="PWH",
                score=3.35,
            ),
        ]
        res_cap = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="ema_pullback",
            side="buy",
            entry=3000.0,
            risk=12.0,
            primary_rr=1.75,
            trig_df=trig,
            setup_df=None,
            active_pools=pdh_barrier,
            cur_atr=4.0,
            tp_floor_px=12.0,
            tp_ceiling_px=28.0,
            params=self.params,
        )
        self.assertIsNotNone(res_cap.target)
        self.assertLess(float(res_cap.target), 3019.0)

        tiny_trig = _make_bars("2026-11-15 08:00", "15min", [1.10000] * 30, half_range=0.00020)
        with patch.dict(
            liquidity_context.CENT_SYMBOL_SPECS,
            {"TESTFX": {"trade_tick_size": Decimal("0.01")}},
            clear=False,
        ):
            res_snap = liquidity_context.select_tiered_clear_path_dol_target(
                symbol="TESTFX",
                poi_kind="ema_pullback",
                side="buy",
                entry=Decimal("1.1000"),
                risk=Decimal("0.0030"),
                primary_rr=1.22,
                trig_df=tiny_trig,
                setup_df=None,
                active_pools=[],
                cur_atr=0.0005,
                tp_floor_px=0.0,
                tp_ceiling_px=0.0,
                params=self.params,
            )
            self.assertIsNone(res_snap.target)
            self.assertEqual(res_snap.rejected_gate, "insufficient_dol_rr_after_snap")

    def test_zero_lookahead_and_1to1_runtime_vs_backtest_parity(self) -> None:
        trig_full = _make_bars("2026-11-15 00:00", "15min", [2995.0 + 0.2 * i for i in range(50)], half_range=2.5)
        setup_full = _make_bars("2026-11-13 00:00", "1h", [2990.0 + 0.3 * i for i in range(75)], half_range=4.0)
        macro_full = _make_bars("2026-11-01 00:00", "4h", [2980.0 + 0.5 * i for i in range(100)], half_range=8.0)

        trig_pit = trig_full.iloc[:40].reset_index(drop=True)
        pit_close = pd.to_datetime(trig_pit.iloc[-1]["datetime"], utc=True) + pd.Timedelta(minutes=15)
        setup_pit = setup_full[pd.to_datetime(setup_full["datetime"], utc=True) + pd.Timedelta(hours=1) <= pit_close].reset_index(drop=True)
        macro_pit = macro_full[pd.to_datetime(macro_full["datetime"], utc=True) + pd.Timedelta(hours=4) <= pit_close].reset_index(drop=True)

        h1_future_mutated = setup_full.copy()
        h1_future_mutated.loc[h1_future_mutated.index[-5:], "high"] = 3500.0
        h4_future_mutated = macro_full.copy()
        h4_future_mutated.loc[h4_future_mutated.index[-3:], "low"] = 2500.0

        h1_cls = pd.to_datetime(h1_future_mutated["datetime"], utc=True) + pd.Timedelta(hours=1)
        h4_cls = pd.to_datetime(h4_future_mutated["datetime"], utc=True) + pd.Timedelta(hours=4)

        z = SMCZone(
            lower=float(trig_pit.iloc[-1]["low"]),
            upper=float(trig_pit.iloc[-1]["high"]),
            side="buy",
            kind="ema_pullback",
            formed_at=pit_close,
        )
        pit_ext = [
            LiquidityPool(
                kind="pdh",
                price=3024.0,
                side="sell",
                formed_at=pd.Timestamp("2026-11-14 00:00", tz="UTC"),
                touch_count=1,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="PDH",
                score=3.20,
            )
        ]

        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            x7_base = next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "X7")
            cfg = replace(
                x7_base,
                tp_mode="tiered_clear_path_dol",
                min_effective_rr=1.22,
                max_dol_rr_cap=1.90,
                outward_extra_rr=0.28,
                dol_front_run_atr=0.11,
                db_path=str(tmp_p / "x7.sqlite3"),
                live_mode=False,
            )
            settings = Settings(_env_file=None, paper_db_path=str(tmp_p / "main.sqlite3"))
            md = MagicMock(spec=MT5MarketDataService)
            md.get_latest_quote.return_value = None
            runner = ExperimentalFlowRunner(cfg, md, settings)
            self.assertIn("1h", runner.required_timeframes())
            self.assertIn("4h", runner.required_timeframes())

            runner._latest_closed_frames = {
                "15min": trig_pit,
                "1h": h1_future_mutated,
                "4h": h4_future_mutated,
            }
            runner.service.open_position_with_risk = MagicMock()
            pos_mock = MagicMock()
            pos_mock.position_id = "p1"
            pos_mock.side = "buy"
            pos_mock.symbol = "XAUUSDc"
            pos_mock.entry_price = Decimal("3003.20")
            pos_mock.stop_loss = Decimal("2990.00")
            pos_mock.take_profit = Decimal("3023.16")
            runner.service.open_position_with_risk.return_value = pos_mock

            q = Quote(
                symbol="XAUUSDc",
                bid=Decimal("3003.00"),
                ask=Decimal("3003.20"),
                time_msc=int(pit_close.timestamp() * 1000),
                cursor=1,
            )

            with (
                patch("app.experimental_flows._get_live_pit_external_pools", return_value=pit_ext),
                patch.object(liquidity_context, "get_symbol_regime_atr_15m", return_value=None),
                patch.object(blp, "_get_pit_external_pools", return_value=pit_ext),
            ):
                ok = runner._execute_entry(
                    side="buy",
                    zone=z,
                    quote=q,
                    trig_df=trig_pit,
                    setup_df=setup_pit,
                    use_live=False,
                    origin_tag="auto_x7",
                    adjust_tp_barriers=True,
                )
                self.assertTrue(ok)
                runner.service.open_position_with_risk.assert_called_once()
                _, _, live_sl, live_tp = runner.service.open_position_with_risk.call_args.args

                bt_clean = blp._compute_live_sl_tp(
                    "XAUUSDc",
                    "X7",
                    "buy",
                    3003.20,
                    z,
                    trig_pit,
                    setup_pit,
                    macro_pit.tail(80).reset_index(drop=True),
                    trig_tf=cfg.trigger_tf,
                    setup_tf=cfg.setup_tf,
                    macro_tf=cfg.macro_tf,
                    swing_left=cfg.swing_left,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    adjust_tp_barriers=True,
                    tp_floor_override=cfg.tp_floor,
                    tp_ceiling_override=cfg.tp_ceiling,
                    regime_atr_15m=None,
                    tp_mode="tiered_clear_path_dol",
                    poi_kind=cfg.poi_kind,
                    eqh_tolerance_atr=cfg.eqh_tolerance_atr,
                    dol_params=self.params,
                    dol_htf_lookup=(
                        setup_pit,
                        pd.to_datetime(setup_pit["datetime"], utc=True) + pd.Timedelta(hours=1),
                        macro_pit,
                        pd.to_datetime(macro_pit["datetime"], utc=True) + pd.Timedelta(hours=4),
                    ),
                )
                bt_future = blp._compute_live_sl_tp(
                    "XAUUSDc",
                    "X7",
                    "buy",
                    3003.20,
                    z,
                    trig_pit,
                    setup_pit,
                    macro_pit.tail(80).reset_index(drop=True),
                    trig_tf=cfg.trigger_tf,
                    setup_tf=cfg.setup_tf,
                    macro_tf=cfg.macro_tf,
                    swing_left=cfg.swing_left,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    adjust_tp_barriers=True,
                    tp_floor_override=cfg.tp_floor,
                    tp_ceiling_override=cfg.tp_ceiling,
                    regime_atr_15m=None,
                    tp_mode="tiered_clear_path_dol",
                    poi_kind=cfg.poi_kind,
                    eqh_tolerance_atr=cfg.eqh_tolerance_atr,
                    dol_params=self.params,
                    dol_htf_lookup=(h1_future_mutated, h1_cls, h4_future_mutated, h4_cls),
                )
                self.assertIsNotNone(bt_clean)
                self.assertEqual(bt_clean, bt_future)
                self.assertAlmostEqual(float(live_sl), bt_clean[0], places=5)
                self.assertAlmostEqual(float(live_tp), bt_clean[1], places=5)

    def test_config_validators_and_api_schema_plumbing(self) -> None:
        base_cfg = ExperimentalFlowConfig(flow_id="X2", name="X2", poi_kind="liq_breakout")
        draft = _validate_and_draft_experimental_config(
            base_cfg,
            {
                "tp_mode": "tiered_clear_path_dol",
                "min_effective_rr": 1.22,
                "max_dol_rr_cap": 1.90,
                "dol_front_run_atr": 0.11,
                "block_on_4h_ob_wall": False,
            },
        )
        self.assertEqual(draft.tp_mode, "tiered_clear_path_dol")
        self.assertEqual(draft.min_effective_rr, 1.22)
        self.assertEqual(draft.max_dol_rr_cap, 1.90)
        self.assertFalse(draft.block_on_4h_ob_wall)

        with self.assertRaises(ValueError):
            _validate_and_draft_experimental_config(base_cfg, {"tp_mode": "invalid_mode"})
        with self.assertRaises(ValueError):
            _validate_and_draft_experimental_config(base_cfg, {"min_effective_rr": 2.10, "max_dol_rr_cap": 1.80})

        req = ExperimentalFlowConfigRequest(tp_mode="tiered_clear_path_dol", max_dol_rr_cap=1.90)
        dumped = req.model_dump(exclude_none=True)
        self.assertEqual(dumped["tp_mode"], "tiered_clear_path_dol")
        self.assertEqual(dumped["max_dol_rr_cap"], 1.90)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            store = PaperStore(tmp_p / "main.sqlite3")
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(tmp_p / "main.sqlite3"))
            mgr = create_isolated_experimental_flow_manager(
                tmp_p, ExperimentalFlowManager, MagicMock(), settings, config_store=store
            )
            snap = mgr.update_flow_config("X2", tp_mode="tiered_clear_path_dol", max_dol_rr_cap=1.90)
            self.assertEqual(snap["tp_mode"], "tiered_clear_path_dol")
            self.assertEqual(snap["max_dol_rr_cap"], 1.90)
            with self.assertRaises(ValueError):
                mgr.update_flow_config("X2", tp_mode="bogus")
            with self.assertRaises(ValueError):
                mgr.update_flow_config("X2", min_effective_rr=2.2, max_dol_rr_cap=1.8)


if __name__ == "__main__":
    unittest.main()
