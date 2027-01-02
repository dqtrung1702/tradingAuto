from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from app.config import Settings, get_settings
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowManager,
    ExperimentalFlowRunner,
)
from app.flow_storage_identity import find_storage_collisions, resolve_flow_storage_identity
from app.market_data import MT5MarketDataService
from app.paper_store import PaperStore
from app.paper_trading import Quote
from app.smc_strategy import (
    SMCZone,
    check_silver_bullet_killzone,
    detect_poi_zones_by_kind,
    find_ote_confluence_zones,
    find_silver_bullet_zones,
)
from scripts.backtest_live_parity import (
    SymbolPriceStream,
    backtest_experimental_poi_flow,
    backtest_silver_bullet_flow,
)
from tests.flow_test_support import create_isolated_experimental_flow_manager


class _DummyMT5:
    def fetch_bars(self, *args, **kwargs):
        return []


class TestWeek2SilverBulletAndOte(unittest.TestCase):
    def test_x11_and_b12_config_seed_and_storage_isolation(self) -> None:
        by_id = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS}
        self.assertIn("X11", by_id)
        self.assertIn("B12", by_id)

        x11 = by_id["X11"]
        self.assertEqual(x11.symbol, "XAUUSDc")
        self.assertEqual(x11.poi_kind, "silver_bullet")
        self.assertEqual((x11.trigger_tf, x11.setup_tf, x11.macro_tf), ("5min", "1h", "4h"))
        self.assertAlmostEqual(x11.displacement_mult, 0.45)
        self.assertAlmostEqual(x11.buffer_atr_mult, 0.55)
        self.assertAlmostEqual(x11.primary_rr, 1.60)
        self.assertTrue(x11.london_ny_only)
        self.assertFalse(x11.align_setup_bias)
        self.assertFalse(x11.live_mode)
        self.assertEqual(x11.db_path, "data/xau_x11_paper_trading.sqlite3")

        b12 = by_id["B12"]
        self.assertEqual(b12.symbol, "BTCUSDc")
        self.assertEqual(b12.poi_kind, "ote_confluence")
        self.assertEqual((b12.trigger_tf, b12.setup_tf, b12.macro_tf), ("5min", "15min", "1h"))
        self.assertAlmostEqual(b12.displacement_mult, 0.42)
        self.assertAlmostEqual(b12.buffer_atr_mult, 0.75)
        self.assertAlmostEqual(b12.primary_rr, 1.60)
        self.assertFalse(b12.london_ny_only)
        self.assertTrue(b12.align_setup_bias)
        self.assertFalse(b12.live_mode)
        self.assertEqual(b12.db_path, "data/btc_b12_paper_trading.sqlite3")

        seed = json.loads(Path("configs/flows_seed.json").read_text(encoding="utf-8"))
        for fid in ("X11", "B12"):
            self.assertIn(fid, seed)
            row = seed[fid]
            cfg = by_id[fid]
            self.assertEqual(row["poi_kind"], cfg.poi_kind)
            self.assertEqual(row["symbol"], cfg.symbol)
            self.assertEqual(row["trigger_tf"], cfg.trigger_tf)
            self.assertEqual(row["setup_tf"], cfg.setup_tf)
            self.assertEqual(row["macro_tf"], cfg.macro_tf)
            self.assertAlmostEqual(float(row["displacement_mult"]), cfg.displacement_mult)
            self.assertAlmostEqual(float(row["buffer_atr_mult"]), cfg.buffer_atr_mult)
            self.assertAlmostEqual(float(row["primary_rr"]), cfg.primary_rr)
            self.assertEqual(bool(row["align_setup_bias"]), cfg.align_setup_bias)
            self.assertIsInstance(row["live_mode"], bool)
            self.assertEqual(row["db_path"], cfg.db_path)

        identities = [
            ident
            for c in DEFAULT_EXPERIMENTAL_FLOWS
            if (ident := resolve_flow_storage_identity(c.symbol, c.flow_id, Path("data"), effective_configs=DEFAULT_EXPERIMENTAL_FLOWS))
            is not None
        ]
        self.assertEqual(len(identities), 34)
        self.assertEqual(find_storage_collisions(identities), {})

    def test_silver_bullet_killzone_dst_boundaries(self) -> None:
        kz_sum_ldn_pre, _ = check_silver_bullet_killzone(pd.Timestamp("2026-07-15 06:59:00Z"), "ldn_nyam_90m")
        kz_sum_ldn_in, d_sum = check_silver_bullet_killzone(pd.Timestamp("2026-07-15 07:00:00Z"), "ldn_nyam_90m")
        kz_sum_ldn_end, _ = check_silver_bullet_killzone(pd.Timestamp("2026-07-15 08:30:00Z"), "ldn_nyam_90m")
        kz_sum_ldn_post, _ = check_silver_bullet_killzone(pd.Timestamp("2026-07-15 08:31:00Z"), "ldn_nyam_90m")
        self.assertIsNone(kz_sum_ldn_pre)
        self.assertEqual(kz_sum_ldn_in, "LDN")
        self.assertEqual(d_sum, 20260715)
        self.assertEqual(kz_sum_ldn_end, "LDN")
        self.assertIsNone(kz_sum_ldn_post)

        kz_win_ny_pre, _ = check_silver_bullet_killzone(pd.Timestamp("2026-12-15 14:29:00Z"), "ldn_nyam_90m")
        kz_win_ny_in, d_win = check_silver_bullet_killzone(pd.Timestamp("2026-12-15 14:30:00Z"), "ldn_nyam_90m")
        kz_win_ny_end, _ = check_silver_bullet_killzone(pd.Timestamp("2026-12-15 16:00:00Z"), "ldn_nyam_90m")
        kz_win_ny_post, _ = check_silver_bullet_killzone(pd.Timestamp("2026-12-15 16:01:00Z"), "ldn_nyam_90m")
        self.assertIsNone(kz_win_ny_pre)
        self.assertEqual(kz_win_ny_in, "NY_AM")
        self.assertEqual(d_win, 20261215)
        self.assertEqual(kz_win_ny_end, "NY_AM")
        self.assertIsNone(kz_win_ny_post)

        kz_60, _ = check_silver_bullet_killzone(pd.Timestamp("2026-12-15 15:05:00Z"), "ldn_nyam_60m")
        kz_60_pre, _ = check_silver_bullet_killzone(pd.Timestamp("2026-12-15 14:45:00Z"), "ldn_nyam_60m")
        self.assertEqual(kz_60, "NY_AM")
        self.assertIsNone(kz_60_pre)

    def _build_silver_bullet_frames(
        self,
        *,
        raid: bool = True,
        reclaim: bool = True,
        outside_killzone: bool = False,
        invalidate_fvg_close: bool = False,
    ) -> tuple[pd.DataFrame, pd.DataFrame]:
        end_close = pd.Timestamp("2026-12-15 12:30:00Z") if outside_killzone else pd.Timestamp("2026-12-15 15:15:00Z")
        n = 120
        dts = pd.date_range(end=end_close - pd.Timedelta(minutes=5), periods=n, freq="5min", tz="UTC")
        opens = [2650.0] * n
        highs = [2651.0] * n
        lows = [2648.0] * n
        closes = [2649.5] * n

        for k in range(20, 95):
            lows[k] = 2645.0
            highs[k] = 2652.0

        highs[112] = 2651.8
        lows[112] = 2649.0
        closes[112] = 2651.2
        highs[113] = 2650.5
        highs[114] = 2650.2

        if raid:
            opens[115] = 2646.5
            highs[115] = 2647.0
            lows[115] = 2643.2
            closes[115] = 2644.5
            opens[116] = 2644.6
            highs[116] = 2649.2
            lows[116] = 2644.4
            closes[116] = 2648.8
            opens[117] = 2648.8
            highs[117] = 2650.5
            lows[117] = 2648.2
            closes[117] = 2650.0
        else:
            opens[115] = 2647.0
            highs[115] = 2648.0
            lows[115] = 2645.8
            closes[115] = 2646.5
            opens[116] = 2646.5
            highs[116] = 2649.2
            lows[116] = 2645.6
            closes[116] = 2648.8
            opens[117] = 2648.8
            highs[117] = 2650.5
            lows[117] = 2648.2
            closes[117] = 2650.0

        if invalidate_fvg_close:
            opens[118] = 2650.0
            highs[118] = 2650.2
            lows[118] = 2646.0
            closes[118] = 2646.2
        else:
            opens[118] = 2650.0
            highs[118] = 2651.2
            lows[118] = 2648.5
            closes[118] = 2650.8

        if reclaim:
            opens[119] = 2646.4 if invalidate_fvg_close else 2650.8
            highs[119] = 2654.8
            lows[119] = 2646.2 if invalidate_fvg_close else 2650.2
            closes[119] = 2654.2
        else:
            opens[119] = 2643.5
            highs[119] = 2644.8
            lows[119] = 2643.0
            closes[119] = 2644.2

        trig_df = pd.DataFrame(
            {"datetime": dts, "open": opens, "high": highs, "low": lows, "close": closes, "volume": [100.0] * n}
        )
        s_dts = pd.date_range(end=end_close - pd.Timedelta(hours=1), periods=30, freq="1h", tz="UTC")
        setup_df = pd.DataFrame(
            {
                "datetime": s_dts,
                "open": [2648.0] * 30,
                "high": [2655.0] * 30,
                "low": [2646.0] * 30,
                "close": [2650.0] * 30,
                "volume": [500.0] * 30,
            }
        )
        return trig_df, setup_df

    def test_find_silver_bullet_zones_buy_sell_symmetry_and_gates(self) -> None:
        trig_buy, setup_buy = self._build_silver_bullet_frames(raid=True, reclaim=True)
        z_buy, kz_b, day_b = find_silver_bullet_zones(trig_buy, setup_buy, "buy", swing_left=2, disp_mult=0.45)
        self.assertEqual(kz_b, "NY_AM")
        self.assertEqual(day_b, 20261215)
        self.assertEqual(len(z_buy), 1)
        self.assertEqual(z_buy[0].kind, "silver_bullet")
        self.assertEqual(z_buy[0].side, "buy")

        pivot = 5300.0
        trig_sell = trig_buy.copy()
        trig_sell["open"] = pivot - trig_buy["open"]
        trig_sell["close"] = pivot - trig_buy["close"]
        trig_sell["high"] = pivot - trig_buy["low"]
        trig_sell["low"] = pivot - trig_buy["high"]
        setup_sell = setup_buy.copy()
        setup_sell["open"] = pivot - setup_buy["open"]
        setup_sell["close"] = pivot - setup_buy["close"]
        setup_sell["high"] = pivot - setup_buy["low"]
        setup_sell["low"] = pivot - setup_buy["high"]

        z_sell, kz_s, day_s = find_silver_bullet_zones(trig_sell, setup_sell, "sell", swing_left=2, disp_mult=0.45)
        self.assertEqual(kz_s, "NY_AM")
        self.assertEqual(day_s, day_b)
        self.assertEqual(len(z_sell), 1)
        self.assertEqual(z_sell[0].side, "sell")
        self.assertAlmostEqual(z_buy[0].upper - z_buy[0].lower, z_sell[0].upper - z_sell[0].lower, places=6)

        t_no_raid, s_df = self._build_silver_bullet_frames(raid=False, reclaim=True)
        s_df_far = s_df.copy()
        s_df_far["low"] = [2600.0] * len(s_df_far)
        self.assertEqual(find_silver_bullet_zones(t_no_raid, s_df_far, "buy")[0], [])

        t_no_reclaim, _ = self._build_silver_bullet_frames(raid=True, reclaim=False)
        self.assertEqual(find_silver_bullet_zones(t_no_reclaim, s_df, "buy")[0], [])

        t_outside, _ = self._build_silver_bullet_frames(raid=True, reclaim=True, outside_killzone=True)
        z_out, kz_out, _ = find_silver_bullet_zones(t_outside, s_df, "buy")
        self.assertEqual(z_out, [])
        self.assertIsNone(kz_out)

        t_inv, _ = self._build_silver_bullet_frames(raid=True, reclaim=True, invalidate_fvg_close=True)
        self.assertEqual(find_silver_bullet_zones(t_inv, s_df, "buy")[0], [])

        self.assertEqual(find_silver_bullet_zones(trig_buy.iloc[:5], setup_buy, "buy")[0], [])
        self.assertEqual(find_silver_bullet_zones(trig_buy.iloc[0:0], setup_buy.iloc[0:0], "sell")[0], [])

    def _build_ote_setup_frame(
        self,
        *,
        break_origin_close: bool = False,
        with_poi_in_ote: bool = True,
    ) -> pd.DataFrame:
        m = 40
        dts = pd.date_range("2026-10-10 00:00:00Z", periods=m, freq="15min", tz="UTC")
        opens = [60500.0] * m
        highs = [60600.0] * m
        lows = [60400.0] * m
        closes = [60500.0] * m

        lows[8] = 60100.0
        closes[8] = 60250.0
        highs[14] = 60850.0
        closes[14] = 60750.0
        lows[18] = 60000.0
        opens[18] = 60350.0
        highs[18] = 60400.0
        closes[18] = 60080.0

        if with_poi_in_ote:
            opens[19] = 60080.0
            lows[19] = 60060.0
            highs[19] = 60320.0
            closes[19] = 60300.0
            opens[20] = 60300.0
            lows[20] = 60280.0
            highs[20] = 60780.0
            closes[20] = 60750.0
            opens[21] = 60750.0
            lows[21] = 60520.0
            highs[21] = 61020.0
            closes[21] = 60980.0
        else:
            for k in range(19, 25):
                step_lo = 60100.0 + (k - 19) * 180.0
                opens[k] = step_lo + 40.0
                lows[k] = step_lo - 100.0
                highs[k] = step_lo + 220.0
                closes[k] = step_lo + 160.0

        opens[24] = 60950.0
        lows[24] = 60900.0
        highs[24] = 61200.0
        closes[24] = 61120.0

        for k in range(25, m):
            opens[k] = 60650.0
            highs[k] = 60720.0
            lows[k] = 60550.0
            closes[k] = 60600.0

        if break_origin_close:
            lows[32] = 59850.0
            closes[32] = 59900.0

        return pd.DataFrame(
            {"datetime": dts, "open": opens, "high": highs, "low": lows, "close": closes, "volume": [100.0] * m}
        )

    def test_find_ote_confluence_zones_symmetry_causality_and_invalidation(self) -> None:
        df_buy = self._build_ote_setup_frame(break_origin_close=False, with_poi_in_ote=True)
        z_buy = detect_poi_zones_by_kind(df_buy, "buy", "ote_confluence", left=2)
        self.assertGreaterEqual(len(z_buy), 1)
        zb = z_buy[-1]
        self.assertEqual(zb.kind, "ote_confluence")
        self.assertEqual(zb.side, "buy")
        self.assertGreaterEqual(pd.Timestamp(zb.effective_confirmed_at), pd.Timestamp(df_buy["datetime"].iloc[24]))
        self.assertGreaterEqual(zb.lower, 60000.0)
        self.assertLessEqual(zb.upper, 61200.0 - 0.618 * 1200.0 + 1e-6)

        pivot = 122000.0
        df_sell = df_buy.copy()
        df_sell["open"] = pivot - df_buy["open"]
        df_sell["close"] = pivot - df_buy["close"]
        df_sell["high"] = pivot - df_buy["low"]
        df_sell["low"] = pivot - df_buy["high"]

        z_sell = find_ote_confluence_zones(df_sell, "sell", left=2)
        self.assertGreaterEqual(len(z_sell), 1)
        zs = z_sell[-1]
        self.assertEqual(zs.side, "sell")
        self.assertAlmostEqual(zb.upper - zb.lower, zs.upper - zs.lower, places=6)
        self.assertEqual(pd.Timestamp(zb.effective_confirmed_at), pd.Timestamp(zs.effective_confirmed_at))

        df_broken = self._build_ote_setup_frame(break_origin_close=True, with_poi_in_ote=True)
        self.assertEqual(find_ote_confluence_zones(df_broken, "buy", left=2), [])

        df_wick_only = df_buy.copy()
        df_wick_only.loc[32, "low"] = 59850.0
        df_wick_only.loc[32, "close"] = 60450.0
        self.assertGreaterEqual(len(find_ote_confluence_zones(df_wick_only, "buy", left=2)), 1)

        self.assertEqual(find_ote_confluence_zones(df_buy.iloc[:10], "buy", left=2), [])
        self.assertEqual(find_ote_confluence_zones(df_buy.iloc[0:0], "sell", left=2), [])

    def test_runner_and_backtest_parity_for_x11_and_b12(self) -> None:
        by_id = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS}
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            x11_cfg = replace(by_id["X11"], db_path=str(tmp / "x11.sqlite3"), live_mode=False)
            r_x11 = ExperimentalFlowRunner(x11_cfg, MagicMock(), get_settings())

            t_ts = pd.date_range("2026-12-15 11:00:00Z", periods=60, freq="5min", tz="UTC")
            s_ts = pd.date_range("2026-12-14 00:00:00Z", periods=40, freq="1h", tz="UTC")
            m_ts = pd.date_range("2026-12-08 00:00:00Z", periods=40, freq="4h", tz="UTC")
            trig_df = pd.DataFrame(
                {
                    "datetime": t_ts,
                    "open": [2650.0] * 59 + [2650.0],
                    "high": [2651.5] * 59 + [2652.0],
                    "low": [2648.5] * 59 + [2649.5],
                    "close": [2650.2] * 59 + [2651.6],
                    "volume": [100.0] * 60,
                }
            )
            setup_df = pd.DataFrame(
                {
                    "datetime": s_ts,
                    "open": [2650.0] * 40,
                    "high": [2655.0] * 40,
                    "low": [2645.0] * 40,
                    "close": [2651.0] * 40,
                    "volume": [200.0] * 40,
                }
            )
            macro_df = pd.DataFrame(
                {
                    "datetime": m_ts,
                    "open": [2645.0] * 40,
                    "high": [2660.0] * 40,
                    "low": [2640.0] * 40,
                    "close": [2652.0] * 40,
                    "volume": [500.0] * 40,
                }
            )
            sb_zone = SMCZone(lower=2650.2, upper=2651.0, side="buy", kind="silver_bullet", formed_at=t_ts[-2])
            q_xau = Quote(
                symbol="XAUUSDc",
                bid=Decimal("2651.5"),
                ask=Decimal("2651.7"),
                time_msc=int((t_ts[-1] + pd.Timedelta(minutes=5)).timestamp() * 1000),
                cursor=0,
            )

            with patch(
                "app.experimental_flows.find_silver_bullet_zones",
                return_value=([sb_zone], "NY_AM", 20261215),
            ), patch.object(r_x11, "_execute_entry", return_value=False):
                r_x11._evaluate_silver_bullet(
                    quote=q_xau,
                    trig_df=trig_df,
                    setup_df=setup_df,
                    macro_bias="buy",
                    latest_ts=t_ts[-1],
                    allow_open=True,
                    use_live=False,
                    origin_tag="auto_x11",
                )
                self.assertEqual(len(r_x11._silver_bullet_seen_zones), 0)
                self.assertEqual(len(r_x11._silver_bullet_used_windows), 0)

            with patch(
                "app.experimental_flows.find_silver_bullet_zones",
                return_value=([sb_zone], "NY_AM", 20261215),
            ), patch.object(r_x11, "_execute_entry", return_value=True) as mock_exec:
                r_x11._evaluate_silver_bullet(
                    quote=q_xau,
                    trig_df=trig_df,
                    setup_df=setup_df,
                    macro_bias="buy",
                    latest_ts=t_ts[-1],
                    allow_open=True,
                    use_live=False,
                    origin_tag="auto_x11",
                )
                self.assertEqual(mock_exec.call_count, 1)
                self.assertEqual(len(r_x11._silver_bullet_seen_zones), 1)
                self.assertIn((20261215, "NY_AM"), r_x11._silver_bullet_used_windows)

                other_zone = SMCZone(lower=2650.4, upper=2651.2, side="buy", kind="silver_bullet", formed_at=t_ts[-1])
                with patch(
                    "app.experimental_flows.find_silver_bullet_zones",
                    return_value=([other_zone], "NY_AM", 20261215),
                ):
                    r_x11._evaluate_silver_bullet(
                        quote=q_xau,
                        trig_df=trig_df,
                        setup_df=setup_df,
                        macro_bias="buy",
                        latest_ts=t_ts[-1],
                        allow_open=True,
                        use_live=False,
                        origin_tag="auto_x11",
                    )
                    self.assertEqual(mock_exec.call_count, 1)
                    self.assertIn("Đã khớp 1 lệnh Silver Bullet", r_x11._latest_status)

            frames_bt = {"5min": trig_df, "1h": setup_df, "4h": macro_df}
            stream_bt = SymbolPriceStream("XAUUSDc", frames_bt, t_ts[0], tmp)
            with patch("scripts.backtest_live_parity.determine_structure_bias", return_value="buy"), patch(
                "scripts.backtest_live_parity.find_silver_bullet_zones",
                return_value=([sb_zone], "NY_AM", 20261215),
            ), patch("scripts.backtest_live_parity._passes_market_context_gate", return_value=True):
                trs_sb = backtest_silver_bullet_flow(
                    "XAUUSDc",
                    "X11",
                    "5min",
                    "1h",
                    "4h",
                    frames_bt,
                    stream_bt,
                    [],
                    t_ts[-2],
                    disp_mult=0.45,
                    buf_mult=0.55,
                    primary_rr=1.60,
                    london_ny_only=True,
                )
                self.assertEqual(len(trs_sb), 1)
                self.assertEqual(trs_sb[0].side, "buy")
                self.assertEqual(trs_sb[0].note, "silver_bullet_ny_am")

            db_p = tmp / "paper_trading.sqlite3"
            store = PaperStore(db_p)
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(db_p))
            mgr = create_isolated_experimental_flow_manager(
                tmp,
                ExperimentalFlowManager,
                MT5MarketDataService(settings, _DummyMT5()),
                settings,
                config_store=store,
            )
            rx11 = mgr.runners["X11"]
            rb12 = mgr.runners["B12"]
            rx11._silver_bullet_seen_zones.add(("buy", t_ts[-2]))
            rx11._silver_bullet_used_windows.add((20261215, "NY_AM"))
            rb12._ote_seen_zones.add(("buy", s_ts[-5]))
            mgr._apply_reloaded_overrides({"X11": {"trigger_tf": "3min"}, "B12": {"trigger_tf": "15min"}})
            self.assertEqual(len(rx11._silver_bullet_seen_zones), 0)
            self.assertEqual(len(rx11._silver_bullet_used_windows), 0)
            self.assertEqual(len(rb12._ote_seen_zones), 0)

            b_t_ts = pd.date_range("2026-12-15 10:00:00Z", periods=60, freq="5min", tz="UTC")
            b_s_ts = pd.date_range("2026-12-15 00:00:00Z", periods=40, freq="15min", tz="UTC")
            b_m_ts = pd.date_range("2026-12-13 00:00:00Z", periods=40, freq="1h", tz="UTC")
            b_trig = pd.DataFrame(
                {
                    "datetime": b_t_ts,
                    "open": [60500.0] * 59 + [60500.0],
                    "high": [60620.0] * 59 + [60750.0],
                    "low": [60420.0] * 59 + [60460.0],
                    "close": [60520.0] * 59 + [60720.0],
                    "volume": [50.0] * 60,
                }
            )
            b_setup = pd.DataFrame(
                {
                    "datetime": b_s_ts,
                    "open": [60500.0] * 40,
                    "high": [60800.0] * 40,
                    "low": [60200.0] * 40,
                    "close": [60600.0] * 40,
                    "volume": [100.0] * 40,
                }
            )
            b_macro = pd.DataFrame(
                {
                    "datetime": b_m_ts,
                    "open": [60400.0] * 40,
                    "high": [61000.0] * 40,
                    "low": [60000.0] * 40,
                    "close": [60700.0] * 40,
                    "volume": [300.0] * 40,
                }
            )
            ote_zone = SMCZone(
                lower=60440.0,
                upper=60560.0,
                side="buy",
                kind="ote_confluence",
                formed_at=b_s_ts[-8],
                confirmed_at=b_s_ts[-5],
            )
            b_frames = {"5min": b_trig, "15min": b_setup, "1h": b_macro}
            b_stream = SymbolPriceStream("BTCUSDc", b_frames, b_t_ts[0], tmp)
            with patch("scripts.backtest_live_parity.determine_structure_bias", return_value="buy"), patch(
                "scripts.backtest_live_parity.detect_poi_zones_by_kind",
                return_value=[ote_zone],
            ), patch("scripts.backtest_live_parity.has_mss_displacement", return_value=True), patch(
                "scripts.backtest_live_parity._passes_market_context_gate", return_value=True
            ):
                trs_ote = backtest_experimental_poi_flow(
                    "BTCUSDc",
                    "B12",
                    "ote_confluence",
                    "5min",
                    "15min",
                    "1h",
                    b_frames,
                    b_stream,
                    [],
                    b_t_ts[-2],
                    disp_mult=0.42,
                    buf_mult=0.75,
                    primary_rr=1.60,
                    align_setup=True,
                )
                self.assertEqual(len(trs_ote), 1)
                self.assertEqual(trs_ote[0].note, "ote_confluence")


if __name__ == "__main__":
    unittest.main()
