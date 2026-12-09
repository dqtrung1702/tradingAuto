from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import liquidity_context as lc  # noqa: E402
from scripts.build_daily_liquidity_map import extract_symbol_map  # noqa: E402


class LiquidityContextAndMapTests(unittest.TestCase):
    def setUp(self) -> None:
        lc.reset_liquidity_map_cache()
        self.tmp = tempfile.TemporaryDirectory()
        self.map_path = Path(self.tmp.name) / "daily_liquidity_map.json"
        payload = {
            "schema_version": 1,
            "generated_at": "2026-11-26T06:30:00+00:00",
            "news_blackout_windows": [
                {
                    "title": "US Core PCE",
                    "currencies": ["USD"],
                    "start_utc": "2026-11-26T13:10:00+00:00",
                    "end_utc": "2026-11-26T13:55:00+00:00",
                },
                {
                    "title": "BoJ Rate Statement",
                    "currencies": ["JPY"],
                    "start_utc": "2026-11-27T03:00:00+00:00",
                    "end_utc": "2026-11-27T04:00:00+00:00",
                },
            ],
            "thin_liquidity_windows": [
                {
                    "title": "US Thanksgiving Holiday",
                    "currencies": ["USD", "XAU"],
                    "start_utc": "2026-11-26T18:00:00+00:00",
                    "end_utc": "2026-11-26T23:00:00+00:00",
                    "min_pool_score": 3.5,
                }
            ],
            "symbols": {
                "XAUUSDc": {
                    "key_levels": [
                        {"kind": "pmh", "side": "sell", "price": 3680.5, "source_tf": "1M", "base_score": 3.4, "label": "PMH (3680.5)"},
                        {"kind": "pwl", "side": "buy", "price": 3425.0, "source_tf": "1w", "base_score": 3.2, "label": "PWL (3425)"},
                    ],
                    "avoid_zones": [
                        {"lower": 3548.0, "upper": 3565.0, "min_pool_score": 3.5, "reason": "4H Choppy Equilibrium"}
                    ],
                }
            },
        }
        self.map_path.write_text(json.dumps(payload), encoding="utf-8")

    def tearDown(self) -> None:
        lc.reset_liquidity_map_cache()
        self.tmp.cleanup()

    def test_currency_specific_news_blackout(self) -> None:
        # 13:30 UTC: US Core PCE chặn XAUUSDc, BTCUSDc, EURUSDc nhưng KHÔNG chặn EURJPYc!
        self.assertIsNotNone(lc.check_news_blackout("XAUUSDc", "2026-11-26T13:30:00+00:00", map_path=self.map_path))
        self.assertIsNotNone(lc.check_news_blackout("BTCUSDc", "2026-11-26T13:30:00+00:00", map_path=self.map_path))
        self.assertIsNone(lc.check_news_blackout("EURJPYc", "2026-11-26T13:30:00+00:00", map_path=self.map_path))

        # 03:30 UTC ngày 27/11: BoJ chặn USDJPYc & EURJPYc nhưng KHÔNG chặn EURUSDc
        self.assertIsNotNone(lc.check_news_blackout("EURJPYc", "2026-11-27T03:30:00+00:00", map_path=self.map_path))
        self.assertIsNone(lc.check_news_blackout("EURUSDc", "2026-11-27T03:30:00+00:00", map_path=self.map_path))

    def test_effective_min_pool_score_raises_in_holiday_or_avoid_zone(self) -> None:
        # Giờ thường + ngoài vùng avoid -> giữ chuẩn 2.5
        sc_norm, note_norm = lc.get_effective_min_pool_score(
            "XAUUSDc", 3590.0, "2026-11-26T10:00:00+00:00", base_score=2.5, map_path=self.map_path
        )
        self.assertEqual(sc_norm, 2.5)
        self.assertIsNone(note_norm)

        # Nằm trong avoid_zone [3548, 3565] -> nâng lên 3.5
        sc_az, note_az = lc.get_effective_min_pool_score(
            "XAUUSDc", 3555.0, "2026-11-26T10:00:00+00:00", base_score=2.5, map_path=self.map_path
        )
        self.assertEqual(sc_az, 3.5)
        self.assertIn("avoid_zone", note_az or "")

        # Rơi vào phiên nghỉ lễ Thanksgiving (19:00 UTC) -> nâng lên 3.5 cho XAU nhưng giữ 2.5 cho EURJPY
        sc_hol, _ = lc.get_effective_min_pool_score(
            "XAUUSDc", 3590.0, "2026-11-26T19:00:00+00:00", base_score=2.5, map_path=self.map_path
        )
        sc_ej, _ = lc.get_effective_min_pool_score(
            "EURJPYc", 174.5, "2026-11-26T19:00:00+00:00", base_score=2.5, map_path=self.map_path
        )
        self.assertEqual(sc_hol, 3.5)
        self.assertEqual(sc_ej, 2.5)

    def test_external_pools_loaded_and_extractor_computes_deterministic_levels(self) -> None:
        pools = lc.get_external_liquidity_pools("XAUUSDc", map_path=self.map_path)
        self.assertEqual(len(pools), 2)
        self.assertEqual({p.kind for p in pools}, {"pmh", "pwl"})

        # Kiểm tra hàm toán học extract_symbol_map
        df_1m = pd.DataFrame({
            "datetime": pd.date_range("2026-10-01", periods=2, freq="30D", tz="UTC"),
            "open": [3500.0, 3550.0], "high": [3700.0, 3620.0], "low": [3400.0, 3480.0], "close": [3550.0, 3580.0],
        })
        df_1w = pd.DataFrame({
            "datetime": pd.date_range("2026-11-09", periods=3, freq="7D", tz="UTC"),
            "open": [3500.0, 3520.0, 3560.0], "high": [3650.0, 3640.0, 3600.0],
            "low": [3450.0, 3430.0, 3510.0], "close": [3520.0, 3560.0, 3580.0],
        })
        df_1d = pd.DataFrame({
            "datetime": pd.date_range("2026-11-01", periods=25, freq="1D", tz="UTC"),
            "open": [3550.0] * 25, "high": [3595.0] * 25, "low": [3520.0] * 25, "close": [3575.0] * 25,
        })
        df_4h = pd.DataFrame({
            "datetime": pd.date_range("2026-11-20", periods=35, freq="4h", tz="UTC"),
            "open": [3560.0] * 35, "high": [3610.0] * 35, "low": [3510.0] * 35, "close": [3575.0] * 35,
        })
        res = extract_symbol_map("XAUUSDc", {"1M": df_1m, "1w": df_1w, "1d": df_1d, "4h": df_4h, "1h": df_4h})
        kinds = {kl["kind"] for kl in res["key_levels"]}
        self.assertIn("pmh", kinds)
        self.assertIn("pml", kinds)
        self.assertIn("pwh", kinds)
        self.assertIn("pwl", kinds)
        self.assertIn("pdh", kinds)
        self.assertIn("pdl", kinds)

    def test_adjust_tp_front_runs_major_htf_barriers_while_respecting_min_reward(self) -> None:
        from decimal import Decimal as D

        # 1. BUY XAUUSDc: entry=3650, planned_tp=3684 vượt qua PMH=3680.5 (ATR=10 -> đệm 0.15*10 = 1.5)
        # -> TP phải được kéo về đón đầu trước PMH tại 3680.5 - 1.5 = 3679.0
        tp_buy = lc.adjust_tp_for_htf_barriers(
            "XAUUSDc", "buy", D("3650.0"), D("3684.0"), atr_val=10.0,
            min_reward=D("12.0"), map_path=self.map_path,
        )
        self.assertEqual(tp_buy, D("3679.0"))

        # 2. BUY nhưng cản quá gần entry khiến front-run < min_reward -> giữ nguyên planned_tp
        tp_keep = lc.adjust_tp_for_htf_barriers(
            "XAUUSDc", "buy", D("3675.0"), D("3695.0"), atr_val=10.0,
            min_reward=D("12.0"), map_path=self.map_path,
        )
        self.assertEqual(tp_keep, D("3695.0"))

        # 3. SELL XAUUSDc: entry=3450, planned_tp=3426 nằm sát trên PWL=3425 (trong vùng magnet 0.25*10=2.5)
        # -> TP đặt đón đầu tại 3425 + 1.5 = 3426.5
        tp_sell = lc.adjust_tp_for_htf_barriers(
            "XAUUSDc", "sell", D("3450.0"), D("3426.0"), atr_val=10.0,
            min_reward=D("12.0"), map_path=self.map_path,
        )
        self.assertEqual(tp_sell, D("3426.5"))

    def test_live_invalidation_wall_room_gate_and_pre_news_shield(self) -> None:
        from decimal import Decimal as D

        # 1. HTF Wall Room Gate: BUY tại 3674 cách PMH (3680.5) chỉ 6.5$ < 1.0R (risk=8.0$) -> bị chặn
        wall_blk = lc.check_htf_wall_room_gate(
            "XAUUSDc", "buy", D("3674.0"), D("8.0"), min_room_rr=D("1.0"), map_path=self.map_path
        )
        self.assertIsNotNone(wall_blk)
        self.assertIn("PMH", wall_blk or "")

        # 2. Live Invalidation: Khi nến 1H đã đóng vượt hẳn PMH (close=3685.0 > 3680.5),
        # PMH bị vô hiệu hóa tức thì -> không còn chặn Luồng 1 nữa!
        htf_broken = pd.DataFrame({
            "datetime": pd.date_range("2026-11-26 08:00", periods=4, freq="1h", tz="UTC"),
            "open": [3670.0, 3675.0, 3682.0, 3685.0],
            "high": [3676.0, 3686.0, 3688.0, 3687.0],
            "low": [3668.0, 3674.0, 3680.0, 3683.0],
            "close": [3675.0, 3685.0, 3686.0, 3686.5],
        })
        wall_after_break = lc.check_htf_wall_room_gate(
            "XAUUSDc", "buy", D("3674.0"), D("8.0"),
            min_room_rr=D("1.0"), htf_frame=htf_broken, map_path=self.map_path,
        )
        self.assertIsNone(wall_after_break)

        # 3. Pre-News Shield: Lúc 13:20 UTC (10 phút trước tin US Core PCE, nằm trong cửa sổ blackout 13:10-13:55),
        # vị thế BUY XAUUSDc entry=3600, SL=3592 (risk=8.0), giá hiện tại=3603.5 (+0.4375R >= 0.35R) -> tự khóa BE!
        sh_ok, sh_sl, sh_ev = lc.check_pre_news_shield(
            "XAUUSDc", "buy", D("3600.0"), D("3592.0"), D("3603.5"),
            initial_risk=D("8.0"), be_offset=D("0.60"),
            at_time="2026-11-26T13:20:00+00:00", map_path=self.map_path,
        )
        self.assertTrue(sh_ok)
        self.assertEqual(sh_sl, D("3600.60"))
        self.assertIn("US Core PCE", sh_ev or "")

        # Ngoài giờ tin (11:00 UTC) -> không kích hoạt sớm
        sh_idle, _, _ = lc.check_pre_news_shield(
            "XAUUSDc", "buy", D("3600.0"), D("3592.0"), D("3603.5"),
            initial_risk=D("8.0"), be_offset=D("0.60"),
            at_time="2026-11-26T11:00:00+00:00", map_path=self.map_path,
        )
        self.assertFalse(sh_idle)

    def test_synthesize_htf_fallback_and_session_levels_from_1h_only(self) -> None:
        # Chỉ có nến 1h (mô phỏng trường hợp chạy offline/sandbox chưa có 1d/1w riêng) -> vẫn tự sinh đủ PDH/PDL, PWH/PWL, Asian H/L & Điểm Tựa Tuần
        n_bars = 24 * 16 + 14
        import math
        bases = [158.80 + 0.85 * math.sin(i / 5.5) + 0.35 * math.cos(i / 17.0) for i in range(n_bars)]
        opens = [bases[i - 1] if i > 0 else bases[0] for i in range(n_bars)]
        df_1h = pd.DataFrame({
            "datetime": pd.date_range("2026-11-10 00:00", periods=n_bars, freq="1h", tz="UTC"),
            "open": opens,
            "high": [max(opens[i], bases[i]) + (0.25 if (i % 24) >= 7 else 0.12) for i in range(n_bars)],
            "low": [min(opens[i], bases[i]) - (0.25 if (i % 24) >= 7 else 0.12) for i in range(n_bars)],
            "close": bases,
        })
        res = extract_symbol_map("USDJPYc", {"1h": df_1h})
        kinds = {kl["kind"] for kl in res["key_levels"]}
        self.assertTrue({"pdh", "pdl"} & kinds or {"pwh", "pwl"} & kinds)
        self.assertTrue({"asia_high", "asia_low"} & kinds)
        self.assertIn("weekly_sr_anchor", kinds)
        # Kiểm tra cờ persistent_sr giữ nguyên Điểm Tựa Tuần ngay cả khi nến 1H quét qua rồi quay lại
        tmp_map = Path(self.tmp.name) / "wk_anchor_test.json"
        tmp_map.write_text(json.dumps({"schema_version": 1, "symbols": {"USDJPYc": res}}), encoding="utf-8")
        lc.reset_liquidity_map_cache()
        sweep_df = pd.DataFrame({
            "datetime": pd.date_range("2026-11-27 00:00", periods=4, freq="1h", tz="UTC"),
            "open": [150.0, 170.0, 158.0, 158.5],
            "high": [171.0, 171.0, 159.0, 159.0],
            "low": [149.0, 149.0, 157.0, 158.0],
            "close": [170.0, 149.5, 158.5, 158.8],
        })
        ext_after = lc.get_external_liquidity_pools("USDJPYc", htf_frame=sweep_df, map_path=tmp_map)
        self.assertTrue(any(p.kind == "weekly_sr_anchor" for p in ext_after))

    def test_smart_merge_preserves_manual_pins_disabled_state_and_hidden_auto_keys(self) -> None:
        now = pd.Timestamp("2026-11-28T10:00:00Z").to_pydatetime()
        existing = {
            "schema_version": 1,
            "news_blackout_windows": [
                {
                    "title": "📌 Khóa NFP Thủ Công",
                    "currencies": ["USD"],
                    "start_utc": "2026-11-28T13:00:00+00:00",
                    "end_utc": "2026-11-28T14:30:00+00:00",
                    "manual": True,
                    "enabled": True,
                },
                {
                    "title": "📌 Tin Cũ Đã Qua",
                    "currencies": ["USD"],
                    "start_utc": "2026-11-27T13:00:00+00:00",
                    "end_utc": "2026-11-27T14:00:00+00:00",
                    "manual": True,
                    "enabled": True,
                },
            ],
            "symbols": {
                "XAUUSDc": {
                    "hidden_auto_keys": [{"kind": "pdh", "price": 3660.0}],
                    "key_levels": [
                        {
                            "kind": "custom_key",
                            "side": "sell",
                            "price": 3705.0,
                            "base_score": 3.8,
                            "label": "📌 Kháng cự Tâm lý 3705",
                            "manual": True,
                            "enabled": True,
                        },
                        {
                            "kind": "pwl",
                            "side": "buy",
                            "price": 3425.0,
                            "base_score": 3.2,
                            "label": "PWL (tạm tắt)",
                            "manual": True,
                            "enabled": False,
                        },
                    ],
                    "avoid_zones": [
                        {
                            "lower": 3620.0,
                            "upper": 3630.0,
                            "min_pool_score": 3.6,
                            "reason": "📌 Vùng sideway chờ Mỹ",
                            "manual": True,
                            "enabled": True,
                        }
                    ],
                }
            },
        }
        fresh_auto = {
            "schema_version": 1,
            "news_blackout_windows": [
                {
                    "title": "BoJ Gov Ueda Speaks",
                    "currencies": ["JPY"],
                    "start_utc": "2026-11-30T00:45:00+00:00",
                    "end_utc": "2026-11-30T01:50:00+00:00",
                }
            ],
            "symbols": {
                "XAUUSDc": {
                    "key_levels": [
                        {"kind": "pdh", "side": "sell", "price": 3660.0, "base_score": 3.0, "label": "PDH (3660)"},
                        {"kind": "pdl", "side": "buy", "price": 3590.0, "base_score": 3.0, "label": "PDL (3590)"},
                        {"kind": "pwl", "side": "buy", "price": 3425.0, "base_score": 3.2, "label": "PWL (3425)"},
                    ],
                    "avoid_zones": [],
                }
            },
        }

        merged = lc.merge_preserving_manual_plan(existing, fresh_auto, now_utc=now)
        # 1. Cửa sổ khóa thủ công còn hạn được giữ lại, tin cũ hết hạn tự dọn, tin auto mới được gộp chung
        titles = [w["title"] for w in merged["news_blackout_windows"]]
        self.assertIn("📌 Khóa NFP Thủ Công", titles)
        self.assertIn("BoJ Gov Ueda Speaks", titles)
        self.assertNotIn("📌 Tin Cũ Đã Qua", titles)

        # 2. Mốc PDH 3660 user đã xóa không bị mọc lại; mốc 3705 ghim thủ công giữ nguyên; mốc PWL 3425 đang tắt giữ nguyên enabled=False
        xau_kls = merged["symbols"]["XAUUSDc"]["key_levels"]
        prices = [kl["price"] for kl in xau_kls]
        self.assertIn(3705.0, prices)
        self.assertIn(3590.0, prices)
        self.assertNotIn(3660.0, prices)

        # Lưu ra file và kiểm tra get_external_liquidity_pools tôn trọng cờ enabled=False
        self.map_path.write_text(json.dumps(merged), encoding="utf-8")
        lc.reset_liquidity_map_cache()
        active_pools = lc.get_external_liquidity_pools("XAUUSDc", map_path=self.map_path)
        active_prices = {p.price for p in active_pools}
        self.assertIn(3705.0, active_prices)
        self.assertIn(3590.0, active_prices)
        self.assertNotIn(3425.0, active_prices)  # PWL đang enabled=False không được kích hoạt

        # Avoid zone ghim thủ công vẫn hoạt động
        sc_az, _ = lc.get_effective_min_pool_score(
            "XAUUSDc", 3625.0, "2026-11-28T11:00:00+00:00", base_score=2.5, map_path=self.map_path
        )
        self.assertEqual(sc_az, 3.6)

    def test_daily_sr_anchor_selective_extraction_and_live_intact_invalidation(self) -> None:
        import math

        n_1h = 24 * 16 + 2
        bases_1h = [3600.0 + 18.0 * math.sin(i / 4.2) + 7.0 * math.cos(i / 11.0) for i in range(n_1h)]
        opens_1h = [bases_1h[i - 1] if i > 0 else bases_1h[0] for i in range(n_1h)]
        df_1h = pd.DataFrame({
            "datetime": pd.date_range("2026-11-12 00:00", periods=n_1h, freq="1h", tz="UTC"),
            "open": opens_1h,
            "high": [max(opens_1h[i], bases_1h[i]) + 4.5 + 0.25 * (i % 3) for i in range(n_1h)],
            "low": [min(opens_1h[i], bases_1h[i]) - 4.5 - 0.25 * (i % 3) for i in range(n_1h)],
            "close": bases_1h,
        })
        n_45m = 96
        bases_45m = [3600.0 + 16.0 * math.sin(i / 3.5) for i in range(n_45m)]
        opens_45m = [bases_45m[i - 1] if i > 0 else bases_45m[0] for i in range(n_45m)]
        df_45m = pd.DataFrame({
            "datetime": pd.date_range("2026-11-25 00:00", periods=n_45m, freq="45min", tz="UTC"),
            "open": opens_45m,
            "high": [max(opens_45m[i], bases_45m[i]) + 4.0 for i in range(n_45m)],
            "low": [min(opens_45m[i], bases_45m[i]) - 4.0 for i in range(n_45m)],
            "close": bases_45m,
        })

        # 1. XAUUSDc nhận daily_sr_anchor từ khung 45min (persistent_sr=False), trong khi EURUSDc tắt chủ đích
        xau_res = extract_symbol_map("XAUUSDc", {"1h": df_1h, "45min": df_45m})
        eur_res = extract_symbol_map("EURUSDc", {"1h": df_1h.assign(open=1.08, high=1.085, low=1.075, close=1.081)})
        xau_daily = [kl for kl in xau_res["key_levels"] if kl["kind"] == "daily_sr_anchor"]
        eur_daily = [kl for kl in eur_res["key_levels"] if kl["kind"] == "daily_sr_anchor"]
        self.assertGreaterEqual(len(xau_daily), 1)
        self.assertTrue(all(kl.get("persistent_sr") is False and kl.get("source_tf") == "45min" for kl in xau_daily))
        self.assertEqual(len(eur_daily), 0)

        # 2. Kiểm tra Live Invalidation: daily_sr_anchor bị xóa ngay khi nến đóng xuyên thủng, còn weekly_sr_anchor vẫn tồn tại
        anchor_map = Path(self.tmp.name) / "daily_vs_weekly_anchor.json"
        anchor_map.write_text(
            json.dumps({
                "schema_version": 1,
                "symbols": {
                    "XAUUSDc": {
                        "key_levels": [
                            {
                                "kind": "daily_sr_anchor",
                                "side": "buy",
                                "price": 3590.0,
                                "source_tf": "45min",
                                "base_score": 3.45,
                                "persistent_sr": False,
                                "formed_at": "2026-11-28T00:00:00+00:00",
                                "label": "🎯 Điểm Tựa Ngày Đáy OB (3590)",
                            },
                            {
                                "kind": "weekly_sr_anchor",
                                "side": "buy",
                                "price": 3590.0,
                                "source_tf": "1h",
                                "base_score": 3.90,
                                "persistent_sr": True,
                                "formed_at": "2026-11-23T00:00:00+00:00",
                                "label": "🎯 Điểm Tựa Tuần H4 Mua (3590)",
                            },
                        ]
                    }
                },
            }),
            encoding="utf-8",
        )
        lc.reset_liquidity_map_cache()

        # Khi nến 45m chỉ rút râu xuống 3587 nhưng đóng cửa tại 3593 (> 3590) -> cả 2 đều còn nguyên vẹn
        intact_df = pd.DataFrame({
            "datetime": pd.date_range("2026-11-28 01:00", periods=4, freq="45min", tz="UTC"),
            "open": [3598.0, 3595.0, 3593.0, 3596.0],
            "high": [3601.0, 3597.0, 3598.0, 3600.0],
            "low": [3594.0, 3587.0, 3591.0, 3594.0],
            "close": [3595.0, 3593.0, 3596.0, 3598.0],
        })
        pools_intact = lc.get_external_liquidity_pools("XAUUSDc", htf_frame=intact_df, map_path=anchor_map)
        self.assertEqual({p.kind for p in pools_intact}, {"daily_sr_anchor", "weekly_sr_anchor"})

        # Khi nến đã đóng xuyên thủng xuống 3584 (< 3590) -> daily_sr_anchor tự hủy tức thì, weekly_sr_anchor giữ nguyên!
        broken_df = pd.DataFrame({
            "datetime": pd.date_range("2026-11-28 01:00", periods=4, freq="45min", tz="UTC"),
            "open": [3598.0, 3595.0, 3584.0, 3586.0],
            "high": [3601.0, 3596.0, 3588.0, 3589.0],
            "low": [3594.0, 3582.0, 3581.0, 3583.0],
            "close": [3595.0, 3584.0, 3586.0, 3587.0],
        })
        pools_broken = lc.get_external_liquidity_pools("XAUUSDc", htf_frame=broken_df, map_path=anchor_map)
        self.assertEqual({p.kind for p in pools_broken}, {"weekly_sr_anchor"})

    def test_per_symbol_plan_profiles_and_macro_boe_config(self) -> None:
        from app.configs import get_plan_profile, get_risk_profile, get_symbol_profile
        from app.econ_calendar import is_tier1_high_impact

        # 1. Ngưỡng lọc Luồng 2 mặc định chuyên biệt theo từng mã (khi không ép cứng base_score)
        sc_xau, _ = lc.get_effective_min_pool_score("XAUUSDc", 3590.0, "2026-11-26T10:00:00+00:00", map_path=self.map_path)
        sc_gbp, _ = lc.get_effective_min_pool_score("GBPUSDc", 1.3000, "2026-11-26T10:00:00+00:00", map_path=self.map_path)
        sc_jpy, _ = lc.get_effective_min_pool_score("USDJPYc", 158.50, "2026-11-26T10:00:00+00:00", map_path=self.map_path)
        sc_btc_wknd, note_wknd = lc.get_effective_min_pool_score(
            "BTCUSDc", 59000.0, "2026-11-28T10:00:00+00:00", map_path=self.map_path  # Thứ Bảy
        )
        self.assertEqual(sc_xau, 2.5)
        self.assertEqual(sc_gbp, 2.5)
        self.assertEqual(sc_jpy, 2.5)
        self.assertEqual(sc_btc_wknd, 3.0)
        self.assertIn("weekend_thin_book", note_wknd or "")

        # 2. Kiểm tra tách bạch hồ sơ 5 mã trong app.configs
        self.assertEqual(get_plan_profile("XAUUSDc").mid_swing_tf, "3h")
        self.assertEqual(get_plan_profile("USDJPYc").mid_swing_tf, "1h")
        self.assertEqual(get_plan_profile("USDJPYc").asia_session_score, 3.15)
        self.assertTrue(get_symbol_profile("GBPUSDc").enable_luong_1)
        self.assertFalse(get_symbol_profile("EURUSDc").enable_luong_1)
        self.assertEqual(get_risk_profile("EURUSDc").abs_min_dist, 0.00075)

        # 3. Kiểm tra lịch kinh tế nhận diện đầy đủ sự kiện High-Impact của Ngân hàng Anh (BoE / GBP)
        self.assertTrue(is_tier1_high_impact("BoE Official Bank Rate", "High", "GBP"))
        self.assertTrue(is_tier1_high_impact("BoE Gov Bailey Speaks", "High", "GBP"))

    def test_cluster_key_levels_merges_nearby_same_side_and_boosts_score(self) -> None:
        from scripts.build_daily_liquidity_map import _cluster_key_levels

        raw = [
            {"kind": "pwh", "side": "sell", "price": 4510.0, "base_score": 3.2, "touch_count": 1, "label": "PWH (4510)"},
            {"kind": "weekly_sr_anchor", "side": "sell", "price": 4511.2, "base_score": 3.4, "touch_count": 2, "persistent_sr": True, "label": "Anchor Sell"},
            # Ngược side (buy) nằm sát 4510.5 -> tuyệt đối không gom vào cụm sell
            {"kind": "daily_sr_anchor", "side": "buy", "price": 4510.5, "base_score": 3.35, "touch_count": 2, "persistent_sr": False, "label": "Anchor Buy"},
            # Cùng side buy nhưng ở xa -> giữ nguyên
            {"kind": "pwl", "side": "buy", "price": 4450.0, "base_score": 3.2, "touch_count": 1, "label": "PWL (4450)"},
        ]
        clustered = _cluster_key_levels("XAUUSDc", raw, cluster_tol=2.0)
        self.assertEqual(len(clustered), 3)

        sell_item = [x for x in clustered if x["side"] == "sell"][0]
        self.assertEqual(sell_item["kind"], "pwh")
        self.assertEqual(sell_item["price"], 4511.2)
        self.assertEqual(sell_item["base_score"], 3.75)
        self.assertEqual(sell_item["merged_count"], 2)
        self.assertEqual(sell_item["merged_kinds"], ["pwh", "weekly_sr_anchor"])
        self.assertTrue(sell_item.get("persistent_sr"))
        self.assertIn("Hợp lưu: Điểm Tựa Tuần (4511.2)", sell_item["label"])

    def test_map_plan_parquet_archive_append_dedup_and_causal_pit_lookup(self) -> None:
        from app.map_plan_archive import (
            MapPlanArchiveIndex,
            append_map_plan_snapshot,
            load_archived_news_windows_msc,
        )

        arch_dir = Path(self.tmp.name) / "map_plan_history"
        snap1 = {
            "generated_at": "2026-12-09T00:00:00+00:00",
            "news_blackout_windows": [
                {
                    "title": "USD CPI",
                    "currencies": ["USD"],
                    "start_utc": "2026-12-09T13:10:00+00:00",
                    "end_utc": "2026-12-09T13:55:00+00:00",
                }
            ],
            "symbols": {
                "XAUUSDc": {
                    "last_price": 3750.0,
                    "key_levels": [
                        {"kind": "pdh", "side": "sell", "price": 3780.0, "base_score": 3.0, "label": "PDH 3780"},
                    ],
                    "avoid_zones": [{"lower": 3740.0, "upper": 3755.0, "min_pool_score": 3.5, "reason": "Chop"}],
                }
            },
        }
        snap2 = {
            "generated_at": "2026-12-09T06:30:00+00:00",
            "news_blackout_windows": [],
            "symbols": {
                "XAUUSDc": {
                    "last_price": 3790.0,
                    "key_levels": [
                        {"kind": "asia_high", "side": "sell", "price": 3805.0, "base_score": 3.1, "label": "Asia High 3805"},
                    ],
                    "avoid_zones": [],
                }
            },
        }

        r1 = append_map_plan_snapshot(snap1, archive_dir=arch_dir, source="test1")
        self.assertTrue(r1["appended"])
        # Ghi trùng snap1 -> không ghi lặp
        r1_dup = append_map_plan_snapshot(snap1, archive_dir=arch_dir, source="test1_dup")
        self.assertFalse(r1_dup["appended"])
        # Ghi snap2 tại 06:30 UTC
        r2 = append_map_plan_snapshot(snap2, archive_dir=arch_dir, source="test2")
        self.assertTrue(r2["appended"])

        idx = MapPlanArchiveIndex("XAUUSDc", archive_dir=arch_dir)
        self.assertEqual(idx.snapshot_count, 2)
        # Trước 00:00 UTC -> chưa có snapshot nào (None)
        self.assertIsNone(idx.get_pools_at(pd.Timestamp("2026-12-08T23:00:00+00:00")))
        # Tại 03:00 UTC -> chỉ thấy PDH 3780 của snap1, tuyệt đối không nhìn trước Asia High 3805 của snap2!
        p_t1 = idx.get_pools_at(pd.Timestamp("2026-12-09T03:00:00+00:00"))
        self.assertIsNotNone(p_t1)
        self.assertEqual([p.price for p in (p_t1 or [])], [3780.0])
        # Tại 08:00 UTC -> thấy Asia High 3805 của snap2
        p_t2 = idx.get_pools_at(pd.Timestamp("2026-12-09T08:00:00+00:00"))
        self.assertEqual([p.price for p in (p_t2 or [])], [3805.0])
        # Cửa sổ tin đỏ lịch sử từ snap1 vẫn được bảo toàn dù snap2 không còn ghi
        nw = load_archived_news_windows_msc("XAUUSDc", archive_dir=arch_dir)
        self.assertEqual(len(nw), 1)
        self.assertEqual(nw[0][2], "USD CPI")


if __name__ == "__main__":
    unittest.main()
