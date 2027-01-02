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

    def test_to_utc_keeps_latest_duplicate_timestamp_deterministically(self) -> None:
        from scripts.build_daily_liquidity_map import _to_utc

        ts_tune = pd.date_range("2026-09-22 04:00", periods=365, freq="4h", tz="UTC")
        df_tune = pd.DataFrame({
            "datetime": ts_tune,
            "open": 161.321,
            "high": 161.321,
            "low": 161.321,
            "close": 161.321,
            "tick_count": 1,
        })
        ts_live = ts_tune[-200:]
        df_live = pd.DataFrame({
            "datetime": ts_live,
            "open": 161.321,
            "high": 161.470,
            "low": 161.270,
            "close": 161.408,
            "tick_count": 1846,
        })
        merged = _to_utc(pd.concat([_to_utc(df_tune), _to_utc(df_live)], ignore_index=True))
        self.assertEqual(len(merged), 365)
        last_row = merged.iloc[-1]
        self.assertAlmostEqual(float(last_row["close"]), 161.408)
        self.assertEqual(int(last_row["tick_count"]), 1846)

    def test_pit_archived_news_blackout_boundaries_anti_lookahead_and_currency_isolation(self) -> None:
        from decimal import Decimal
        from unittest.mock import patch
        import numpy as np
        from app.map_plan_archive import (
            append_map_plan_snapshot,
            load_archived_news_windows_pit_msc,
        )
        from scripts.backtest_live_parity import (
            SymbolPriceStream,
            _check_pit_news_blackout,
            _merge_archived_news_windows,
            _sim_forward_live_parity,
        )

        arch_dir = Path(self.tmp.name) / "pit_news_history"
        self.assertEqual(load_archived_news_windows_pit_msc("GBPUSDc", archive_dir=arch_dir), [])

        snap_1330 = {
            "generated_at": "2026-12-15T06:32:00+00:00",
            "news_blackout_windows": [
                {
                    "title": "GBP UK Claimant Count Change",
                    "currencies": ["GBP"],
                    "start_utc": "2026-12-15T06:40:00+00:00",
                    "end_utc": "2026-12-15T07:25:00+00:00",
                }
            ],
            "symbols": {
                "GBPUSDc": {
                    "last_price": 1.2840,
                    "key_levels": [{"kind": "pdh", "side": "sell", "price": 1.2920, "base_score": 3.0}],
                    "avoid_zones": [],
                }
            },
        }
        snap_1830 = {
            "generated_at": "2026-12-15T11:31:00+00:00",
            "news_blackout_windows": [
                {
                    "title": "GBP Retroactive Window",
                    "currencies": ["GBP"],
                    "start_utc": "2026-12-15T05:00:00+00:00",
                    "end_utc": "2026-12-15T05:30:00+00:00",
                }
            ],
            "symbols": {
                "GBPUSDc": {
                    "last_price": 1.2835,
                    "key_levels": [{"kind": "asia_high", "side": "sell", "price": 1.2849, "base_score": 2.95}],
                    "avoid_zones": [],
                }
            },
        }
        append_map_plan_snapshot(snap_1330, archive_dir=arch_dir, source="shift_1330")
        append_map_plan_snapshot(snap_1830, archive_dir=arch_dir, source="shift_1830")

        gbp_pit = load_archived_news_windows_pit_msc("GBPUSDc", archive_dir=arch_dir)
        self.assertEqual(len(gbp_pit), 2)
        self.assertEqual(load_archived_news_windows_pit_msc("XAUUSDc", archive_dir=arch_dir), [])
        self.assertEqual(load_archived_news_windows_pit_msc("EURUSDc", archive_dir=arch_dir), [])

        with patch("app.map_plan_archive.DEFAULT_ARCHIVE_DIR", arch_dir), \
             patch("app.liquidity_context.load_liquidity_map", return_value={"generated_at": "2026-12-15T11:31:00+00:00", "news_blackout_windows": []}):
            merged = _merge_archived_news_windows("GBPUSDc", [])
            self.assertFalse(_check_pit_news_blackout("GBPUSDc", pd.Timestamp("2026-12-15T06:39:59.999000+00:00"), merged))
            self.assertTrue(_check_pit_news_blackout("GBPUSDc", pd.Timestamp("2026-12-15T06:40:00+00:00"), merged))
            self.assertTrue(_check_pit_news_blackout("GBPUSDc", pd.Timestamp("2026-12-15T07:15:00+00:00"), merged))
            self.assertTrue(_check_pit_news_blackout("GBPUSDc", pd.Timestamp("2026-12-15T07:25:00+00:00"), merged))
            self.assertFalse(_check_pit_news_blackout("GBPUSDc", pd.Timestamp("2026-12-15T07:25:00.001000+00:00"), merged))
            self.assertFalse(_check_pit_news_blackout("GBPUSDc", pd.Timestamp("2026-12-15T05:15:00+00:00"), merged))

        t0 = int(pd.Timestamp("2026-12-15T05:10:00+00:00").timestamp() * 1000)
        tick_dir = Path(self.tmp.name) / "ticks"
        (tick_dir / "GBPUSDc").mkdir(parents=True, exist_ok=True)
        pd.DataFrame({
            "time_msc": [t0, t0 + 10_000, t0 + 20_000],
            "bid": [1.2800, 1.2806, 1.2785],
            "ask": [1.2801, 1.2807, 1.2786],
        }).to_parquet(tick_dir / "GBPUSDc" / "2026-12.parquet", index=False)
        stream = SymbolPriceStream("GBPUSDc", {}, pd.Timestamp("2026-12-15T05:00:00+00:00"), tick_dir)
        future_known = int(pd.Timestamp("2026-12-15T11:31:00+00:00").timestamp() * 1000)
        sim_no_lookahead = _sim_forward_live_parity(
            "GBPUSDc", stream, t0, "buy", 1.2801, 1.2786, 1.2831, 0.0015, Decimal("0.10"),
            momentum_df=pd.DataFrame(), momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[], news_windows_msc=[(t0 - 60_000, t0 + 60_000, "Retroactive", future_known)],
        )
        self.assertEqual(sim_no_lookahead["outcome"], "SL")

    def test_pit_archived_news_window_revocation_and_readd(self) -> None:
        from decimal import Decimal
        from unittest.mock import patch
        import numpy as np
        from app.map_plan_archive import (
            append_map_plan_snapshot,
            load_archived_news_windows_pit_msc,
        )
        from scripts.backtest_live_parity import (
            SymbolPriceStream,
            _check_pit_news_blackout,
            _merge_archived_news_windows,
            _sim_forward_live_parity,
        )

        arch_dir = Path(self.tmp.name) / "pit_news_revoke_history"
        snap_pin = {
            "generated_at": "2026-12-21T13:53:16+00:00",
            "news_blackout_windows": [
                {
                    "title": "FOMC",
                    "currencies": ["USD"],
                    "start_utc": "2026-12-21T19:00:00+00:00",
                    "end_utc": "2026-12-21T20:00:00+00:00",
                    "source": "manual_user_pin",
                    "manual": True,
                }
            ],
            "symbols": {
                "XAUUSDc": {
                    "last_price": 3626.0,
                    "key_levels": [{"kind": "pdh", "side": "sell", "price": 3660.0, "base_score": 3.0}],
                    "avoid_zones": [],
                }
            },
        }
        snap_hourly_removed = {
            "generated_at": "2026-12-21T14:00:17+00:00",
            "news_blackout_windows": [],
            "symbols": {
                "XAUUSDc": {
                    "last_price": 3625.0,
                    "key_levels": [{"kind": "pdh", "side": "sell", "price": 3660.0, "base_score": 3.0}],
                    "avoid_zones": [],
                }
            },
        }
        append_map_plan_snapshot(snap_pin, archive_dir=arch_dir, source="manual_pin")
        append_map_plan_snapshot(snap_hourly_removed, archive_dir=arch_dir, source="runtime_1h_barclose")

        pit = load_archived_news_windows_pit_msc("XAUUSDc", archive_dir=arch_dir)
        self.assertEqual(len(pit), 1)
        expected_revoked = int(pd.Timestamp("2026-12-21T14:00:17+00:00").timestamp() * 1000)
        self.assertEqual(pit[0][4], expected_revoked)

        with patch("app.map_plan_archive.DEFAULT_ARCHIVE_DIR", arch_dir), \
             patch("app.liquidity_context.load_liquidity_map", return_value={"generated_at": "2026-12-21T14:00:17+00:00", "news_blackout_windows": []}):
            merged = _merge_archived_news_windows("XAUUSDc", [])
            self.assertFalse(_check_pit_news_blackout("XAUUSDc", pd.Timestamp("2026-12-21T19:00:00+00:00"), merged))
            self.assertFalse(_check_pit_news_blackout("XAUUSDc", pd.Timestamp("2026-12-21T19:30:00+00:00"), merged))

        t0 = int(pd.Timestamp("2026-12-21T19:04:30+00:00").timestamp() * 1000)
        t_in = int(pd.Timestamp("2026-12-21T19:05:00+00:00").timestamp() * 1000)
        t_sl = int(pd.Timestamp("2026-12-21T19:05:30+00:00").timestamp() * 1000)
        tick_dir = Path(self.tmp.name) / "ticks_revoke"
        (tick_dir / "XAUUSDc").mkdir(parents=True, exist_ok=True)
        pd.DataFrame({
            "time_msc": [t0, t_in, t_sl],
            "bid": [3620.0, 3616.0, 3631.0],
            "ask": [3620.2, 3616.2, 3631.2],
        }).to_parquet(tick_dir / "XAUUSDc" / "2026-12.parquet", index=False)
        stream = SymbolPriceStream("XAUUSDc", {}, pd.Timestamp("2026-12-21T18:00:00+00:00"), tick_dir)
        sim_revoked = _sim_forward_live_parity(
            "XAUUSDc", stream, t0, "sell", 3620.0, 3630.0, 3604.0, 10.0, Decimal("0.07"),
            momentum_df=pd.DataFrame(), momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[], news_windows_msc=pit,
        )
        self.assertEqual(sim_revoked["outcome"], "SL")
        self.assertNotIn("PreNewsBE", sim_revoked["lifecycle_note"])

        snap_readd = {
            "generated_at": "2026-12-21T18:30:00+00:00",
            "news_blackout_windows": [
                {
                    "title": "FOMC",
                    "currencies": ["USD"],
                    "start_utc": "2026-12-21T19:00:00+00:00",
                    "end_utc": "2026-12-21T20:00:00+00:00",
                    "source": "manual_user_pin",
                    "manual": True,
                }
            ],
            "symbols": {
                "XAUUSDc": {
                    "last_price": 3621.0,
                    "key_levels": [{"kind": "pdh", "side": "sell", "price": 3661.0, "base_score": 3.0}],
                    "avoid_zones": [],
                }
            },
        }
        append_map_plan_snapshot(snap_readd, archive_dir=arch_dir, source="manual_readd")
        pit_readd = load_archived_news_windows_pit_msc("XAUUSDc", archive_dir=arch_dir)
        self.assertEqual(len(pit_readd), 2)
        self.assertEqual(pit_readd[0][4], expected_revoked)
        self.assertIsNone(pit_readd[1][4])
        self.assertTrue(_check_pit_news_blackout("XAUUSDc", pd.Timestamp("2026-12-21T19:00:00+00:00"), pit_readd))
        sim_readd = _sim_forward_live_parity(
            "XAUUSDc", stream, t0, "sell", 3620.0, 3630.0, 3604.0, 10.0, Decimal("0.07"),
            momentum_df=pd.DataFrame(), momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[], news_windows_msc=pit_readd,
        )
        self.assertEqual(sim_readd["outcome"], "BE")
        self.assertIn("PreNewsBE", sim_readd["lifecycle_note"])

        arch_mid = Path(self.tmp.name) / "pit_news_mid_revoke"
        append_map_plan_snapshot({
            "generated_at": "2026-12-21T13:00:00+00:00",
            "news_blackout_windows": [{
                "title": "MidRevoke",
                "currencies": ["USD"],
                "start_utc": "2026-12-21T14:00:00+00:00",
                "end_utc": "2026-12-21T15:00:00+00:00",
            }],
            "symbols": {"XAUUSDc": {"last_price": 3620.0, "key_levels": [{"kind": "pdh", "side": "sell", "price": 3660.0, "base_score": 3.0}], "avoid_zones": []}},
        }, archive_dir=arch_mid, source="s1")
        append_map_plan_snapshot({
            "generated_at": "2026-12-21T14:30:00+00:00",
            "news_blackout_windows": [],
            "symbols": {"XAUUSDc": {"last_price": 3620.0, "key_levels": [{"kind": "pdh", "side": "sell", "price": 3660.0, "base_score": 3.0}], "avoid_zones": []}},
        }, archive_dir=arch_mid, source="s2")
        pit_mid = load_archived_news_windows_pit_msc("XAUUSDc", archive_dir=arch_mid)
        self.assertTrue(_check_pit_news_blackout("XAUUSDc", pd.Timestamp("2026-12-21T14:15:00+00:00"), pit_mid))
        self.assertFalse(_check_pit_news_blackout("XAUUSDc", pd.Timestamp("2026-12-21T14:30:00+00:00"), pit_mid))

    def test_causal_as_of_utc_session_boundaries_and_closed_only_store(self) -> None:
        df_1m = pd.DataFrame({
            "datetime": pd.to_datetime(["2026-10-01T00:00:00Z", "2026-11-01T00:00:00Z"], utc=True),
            "open": [3450.0, 3550.0],
            "high": [3650.0, 4148.65],
            "low": [3380.0, 3426.35],
            "close": [3550.0, 3700.0],
        })
        df_1w_closed_only = pd.DataFrame({
            "datetime": pd.to_datetime(["2026-11-29T00:00:00Z", "2026-12-06T00:00:00Z"], utc=True),
            "open": [3600.0, 3680.0],
            "high": [3750.0, 3854.35],
            "low": [3570.68, 3641.28],
            "close": [3680.0, 3710.0],
        })
        df_1d_closed_only = pd.DataFrame({
            "datetime": pd.date_range("2026-11-25", "2026-12-15", freq="1D", tz="UTC"),
            "open": [3680.0] * 21,
            "high": [3710.0] * 20 + [3745.50],
            "low": [3660.0] * 20 + [3655.20],
            "close": [3690.0] * 21,
        })
        h1_idx = pd.date_range("2026-12-14 00:00", "2026-12-16 21:00", freq="1h", tz="UTC")
        h_vals = []
        l_vals = []
        for ts in h1_idx:
            if ts.day == 16 and ts.hour < 7:
                h_vals.append(3704.20)
                l_vals.append(3682.10)
            elif ts.day == 16 and 7 <= ts.hour < 12:
                h_vals.append(3698.80)
                l_vals.append(3676.40)
            elif ts.day == 16 and 13 <= ts.hour < 21:
                h_vals.append(3715.60)
                l_vals.append(3670.30)
            else:
                h_vals.append(3695.0)
                l_vals.append(3685.0)
        df_1h = pd.DataFrame({
            "datetime": h1_idx,
            "open": [3690.0] * len(h1_idx),
            "high": h_vals,
            "low": l_vals,
            "close": [3690.0] * len(h1_idx),
        })
        frames = {"1M": df_1m, "1w": df_1w_closed_only, "1d": df_1d_closed_only, "1h": df_1h}

        res_0659 = extract_symbol_map("XAUUSDc", frames, as_of_utc="2026-12-16T06:59:59+00:00")
        kinds_0659 = {kl["kind"]: kl for kl in res_0659["key_levels"]}
        self.assertNotIn("asia_high", kinds_0659)
        self.assertNotIn("asia_low", kinds_0659)
        self.assertEqual(kinds_0659["pdh"]["price"], 3745.50)
        self.assertEqual(kinds_0659["pdl"]["price"], 3655.20)
        self.assertEqual(kinds_0659["pwh"]["price"], 3854.35)
        self.assertEqual(kinds_0659["pwl"]["price"], 3641.28)
        self.assertEqual(kinds_0659["pmh"]["price"], 4148.65)
        self.assertEqual(kinds_0659["pml"]["price"], 3426.35)

        res_0700 = extract_symbol_map("XAUUSDc", frames, as_of_utc="2026-12-16T07:00:00+00:00")
        kinds_0700 = {kl["kind"]: kl for kl in res_0700["key_levels"]}
        self.assertEqual(kinds_0700["asia_high"]["price"], 3704.20)
        self.assertEqual(kinds_0700["asia_low"]["price"], 3682.10)
        self.assertNotIn("london_high", kinds_0700)

        res_1159 = extract_symbol_map("XAUUSDc", frames, as_of_utc="2026-12-16T11:59:59+00:00")
        self.assertNotIn("london_high", {kl["kind"] for kl in res_1159["key_levels"]})

        res_1200 = extract_symbol_map("XAUUSDc", frames, as_of_utc="2026-12-16T12:00:00+00:00")
        kinds_1200 = {kl["kind"]: kl for kl in res_1200["key_levels"]}
        self.assertEqual(kinds_1200["london_high"]["price"], 3698.80)
        self.assertEqual(kinds_1200["london_low"]["price"], 3676.40)

        res_2059 = extract_symbol_map("XAUUSDc", frames, as_of_utc="2026-12-16T20:59:59+00:00")
        ny_2059 = [kl for kl in res_2059["key_levels"] if kl["kind"] == "ny_high"]
        self.assertTrue(all(kl["price"] != 3715.60 for kl in ny_2059))

        res_2100 = extract_symbol_map("XAUUSDc", frames, as_of_utc="2026-12-16T21:00:00+00:00")
        kinds_2100 = {kl["kind"]: kl for kl in res_2100["key_levels"]}
        self.assertEqual(kinds_2100["ny_high"]["price"], 3715.60)
        self.assertEqual(kinds_2100["ny_low"]["price"], 3670.30)

        df_1d_with_forming = pd.concat([
            df_1d_closed_only,
            pd.DataFrame({
                "datetime": pd.to_datetime(["2026-12-16T00:00:00Z"], utc=True),
                "open": [3690.0],
                "high": [3999.0],
                "low": [3300.0],
                "close": [3690.0],
            }),
        ], ignore_index=True)
        res_no_leak = extract_symbol_map(
            "XAUUSDc",
            {**frames, "1d": df_1d_with_forming},
            as_of_utc="2026-12-16T12:00:00+00:00",
        )
        kinds_no_leak = {kl["kind"]: kl for kl in res_no_leak["key_levels"]}
        self.assertEqual(kinds_no_leak["pdh"]["price"], 3745.50)
        self.assertEqual(kinds_no_leak["pdl"]["price"], 3655.20)

    def test_mixed_iso8601_timestamps_persistent_clusters_and_avoid_zone_pit_index(self) -> None:
        from app.map_plan_archive import (
            MapPlanArchiveIndex,
            MapPlanAvoidZoneArchiveIndex,
            append_map_plan_snapshot,
        )

        arch_dir = Path(self.tmp.name) / "mixed_iso_history"
        snap_micro = {
            "generated_at": "2026-12-09T11:31:44.106677+00:00",
            "symbols": {
                "BTCUSDc": {
                    "last_price": 47000.0,
                    "key_levels": [
                        {
                            "kind": "pdh",
                            "side": "sell",
                            "price": 48083.44,
                            "base_score": 4.2,
                            "persistent_sr": True,
                            "formed_at": "2026-12-08T00:00:00+00:00",
                            "label": "PDH + Weekly Anchor",
                        }
                    ],
                    "avoid_zones": [
                        {"lower": 46800.0, "upper": 47200.0, "min_pool_score": 3.05, "reason": "Chop"}
                    ],
                }
            },
        }
        snap_no_micro = {
            "generated_at": "2026-11-08T23:30:00+00:00",
            "symbols": {
                "BTCUSDc": {
                    "last_price": 74500.0,
                    "key_levels": [
                        {
                            "kind": "pdl",
                            "side": "buy",
                            "price": 73200.0,
                            "base_score": 3.0,
                            "persistent_sr": False,
                            "formed_at": "2026-11-07T00:00:00+00:00",
                            "label": "PDL",
                        }
                    ],
                    "avoid_zones": [
                        {"lower": 74000.0, "upper": 74800.0, "min_pool_score": 3.15, "reason": "Nov Chop"}
                    ],
                }
            },
        }
        append_map_plan_snapshot(snap_micro, archive_dir=arch_dir, source="seed_micro")
        append_map_plan_snapshot(snap_no_micro, archive_dir=arch_dir, source="backfill_nomicro")

        kl_idx = MapPlanArchiveIndex("BTCUSDc", archive_dir=arch_dir)
        self.assertEqual(kl_idx.snapshot_count, 2)
        nov_pools = kl_idx.get_pools_at(pd.Timestamp("2026-11-09T02:00:00Z"))
        self.assertIsNotNone(nov_pools)
        self.assertEqual([p.price for p in (nov_pools or [])], [73200.0])

        htf_swept = pd.DataFrame({
            "datetime": pd.date_range("2026-12-09 08:00", periods=4, freq="1h", tz="UTC"),
            "open": [47500.0, 48200.0, 48300.0, 47900.0],
            "high": [48250.0, 48400.0, 48400.0, 48000.0],
            "low": [47400.0, 48000.0, 47800.0, 47700.0],
            "close": [48200.0, 48300.0, 47900.0, 47850.0],
        })
        dec_pools = kl_idx.get_pools_at(pd.Timestamp("2026-12-09T12:00:00Z"), htf_frame=htf_swept)
        self.assertEqual([p.price for p in (dec_pools or [])], [48083.44])

        az_idx = MapPlanAvoidZoneArchiveIndex("BTCUSDc", archive_dir=arch_dir)
        self.assertEqual(az_idx.snapshot_count, 2)
        hit_nov, sc_nov, note_nov = az_idx.lookup_at(74500.0, pd.Timestamp("2026-11-09T02:00:00Z"))
        self.assertTrue(hit_nov)
        self.assertEqual(sc_nov, 3.15)
        self.assertIn("avoid_zone", note_nov or "")
        hit_stale, sc_stale, _ = az_idx.lookup_at(74500.0, pd.Timestamp("2026-11-15T00:00:00Z"))
        self.assertFalse(hit_stale)
        self.assertIsNone(sc_stale)

    def test_external_pools_override_and_econ_calendar_preserves_researched_events(self) -> None:
        from datetime import datetime, timezone
        from decimal import Decimal as D
        from app.econ_calendar import fetch_and_update_events
        from app.smc_strategy import LiquidityPool

        pit_pools = [
            LiquidityPool(kind="pmh", price=3680.0, side="sell", score=3.4, tier="major", priority=1, name="PMH 3680"),
            LiquidityPool(kind="pml", price=3420.0, side="buy", score=3.4, tier="major", priority=1, name="PML 3420"),
        ]
        empty_map = Path(self.tmp.name) / "empty_map.json"
        empty_map.write_text(json.dumps({"schema_version": 1, "symbols": {}}), encoding="utf-8")

        tp_b = lc.adjust_tp_for_htf_barriers(
            "XAUUSDc", "buy", D("3650.0"), D("3685.0"), 10.0,
            min_reward=D("12.0"), map_path=empty_map, external_pools=pit_pools,
        )
        tp_s = lc.adjust_tp_for_htf_barriers(
            "XAUUSDc", "sell", D("3450.0"), D("3415.0"), 10.0,
            min_reward=D("12.0"), map_path=empty_map, external_pools=pit_pools,
        )
        self.assertEqual(tp_b, D("3678.5"))
        self.assertEqual(tp_s, D("3421.5"))

        blk_b = lc.check_htf_wall_room_gate(
            "XAUUSDc", "buy", D("3675.0"), D("10.0"), min_room_rr=D("0.6"), map_path=empty_map, external_pools=pit_pools
        )
        blk_s = lc.check_htf_wall_room_gate(
            "XAUUSDc", "sell", D("3425.0"), D("10.0"), min_room_rr=D("0.6"), map_path=empty_map, external_pools=pit_pools
        )
        self.assertIsNotNone(blk_b)
        self.assertIsNotNone(blk_s)

        cal_dir = Path(self.tmp.name) / "cal_merge"
        cal_dir.mkdir(parents=True, exist_ok=True)
        now_dt = datetime.now(timezone.utc)
        fut_start = (pd.Timestamp(now_dt) + pd.Timedelta(hours=6)).isoformat()
        fut_end = (pd.Timestamp(now_dt) + pd.Timedelta(hours=7)).isoformat()
        old_start = (pd.Timestamp(now_dt) - pd.Timedelta(hours=5)).isoformat()
        old_end = (pd.Timestamp(now_dt) - pd.Timedelta(hours=4)).isoformat()
        feed_time = (pd.Timestamp(now_dt) + pd.Timedelta(hours=10)).isoformat()

        (cal_dir / "today_events.json").write_text(
            json.dumps({
                "macro_summary": "Lịch tra cứu search_web chuẩn",
                "news_blackout_windows": [
                    {"title": "JPY BoJ Press Conference", "currencies": ["JPY"], "start_utc": fut_start, "end_utc": fut_end, "source": "Bank of Japan"},
                    {"title": "Expired Event", "currencies": ["USD"], "start_utc": old_start, "end_utc": old_end, "source": "BLS"},
                ],
                "thin_liquidity_windows": [],
            }),
            encoding="utf-8",
        )
        (cal_dir / "econ_calendar_cache.json").write_text(
            json.dumps({
                "fetched_at": now_dt.isoformat(),
                "events": [{"title": "US Retail Sales m/m", "country": "USD", "impact": "High", "date": feed_time}],
            }),
            encoding="utf-8",
        )
        res_ev = fetch_and_update_events(cal_dir)
        titles = [w["title"] for w in res_ev["news_blackout_windows"]]
        self.assertIn("JPY BoJ Press Conference", titles)
        self.assertTrue(any("Retail Sales" in t for t in titles))
        self.assertNotIn("Expired Event", titles)
        self.assertEqual(res_ev["macro_summary"], "Lịch tra cứu search_web chuẩn")

    def test_rebuild_all_symbols_plan_sync_skip_if_unchanged_and_live_pit_flip_lookup(self) -> None:
        from unittest.mock import patch
        from app import experimental_flows as ef
        from app import plan_api

        custom_map = Path(self.tmp.name) / "custom_pit_map.json"
        custom_map.write_text(
            json.dumps({
                "schema_version": 1,
                "symbols": {
                    "BTCUSDc": {
                        "key_levels": [
                            {
                                "kind": "ny_low",
                                "side": "buy",
                                "price": 44590.06,
                                "base_score": 3.2,
                                "formed_at": "2026-12-15T20:00:00+00:00",
                                "label": "US ETF Low",
                            },
                            {
                                "kind": "asia_low",
                                "side": "buy",
                                "price": 44100.0,
                                "base_score": 3.1,
                                "formed_at": "2026-12-16T06:00:00+00:00",
                                "label": "Future Asia Low",
                            },
                        ]
                    }
                },
            }),
            encoding="utf-8",
        )
        lc.reset_liquidity_map_cache()
        ef._reset_live_pit_archive_cache()
        lc.load_liquidity_map(custom_map)
        with patch.object(lc, "DEFAULT_MAP_PATH", custom_map):
            pools_early = ef._get_live_pit_external_pools(
                "BTCUSDc",
                pd.Timestamp("2026-12-16T00:40:00+00:00"),
                pd.DataFrame(),
            )
            self.assertEqual([p.price for p in pools_early], [44590.06])

        plan_dir = Path(self.tmp.name) / "plan_sync_dir"
        ohlcv_dir = plan_dir / "ohlcv"
        plan_map = plan_dir / "daily_liquidity_map.json"
        plan_dir.mkdir(parents=True, exist_ok=True)
        plan_map.write_text(
            json.dumps({
                "schema_version": 1,
                "symbols": {
                    "BTCUSDc": {
                        "key_levels": [
                            {"kind": "custom_key", "side": "sell", "price": 50000.0, "base_score": 3.8, "manual": True, "enabled": True, "label": "Manual 50k"}
                        ],
                        "avoid_zones": [],
                    }
                },
            }),
            encoding="utf-8",
        )
        from app.ohlcv_store import ParquetOHLCVStore

        st = ParquetOHLCVStore(str(ohlcv_dir))
        df_h1 = pd.DataFrame({
            "datetime": pd.date_range("2026-12-01 00:00", periods=24 * 15, freq="1h", tz="UTC"),
            "open": [45000.0] * (24 * 15),
            "high": [45200.0] * (24 * 15),
            "low": [44800.0] * (24 * 15),
            "close": [45100.0] * (24 * 15),
        })
        st.save_frame("1h", "BTCUSDc", df_h1)

        class DummySettings:
            pass

        ds = DummySettings()
        ds.ohlcv_dir = str(ohlcv_dir)
        lc.reset_liquidity_map_cache()
        with patch.object(lc, "DEFAULT_MAP_PATH", plan_map), \
             patch("app.map_plan_archive.DEFAULT_ARCHIVE_DIR", plan_dir / "archive"), \
             patch.object(plan_api, "_REAL_MAP_PATH", plan_map.resolve()), \
             patch.object(plan_api, "get_settings", return_value=ds), \
             patch.object(plan_api, "LIVE_SYMBOLS", ("BTCUSDc",)):
            first = plan_api.rebuild_all_symbols_plan_sync(
                None,
                notify_source=None,
                as_of_utc=pd.Timestamp("2026-12-15T12:00:05Z").to_pydatetime(),
                refresh_calendar=False,
                skip_if_unchanged=True,
            )
            first_ts = first.get("updated_at")
            kls_btc = first["symbols"]["BTCUSDc"]["key_levels"]
            self.assertTrue(any(kl.get("manual") and kl["price"] == 50000.0 for kl in kls_btc))
            second = plan_api.rebuild_all_symbols_plan_sync(
                None,
                notify_source=None,
                as_of_utc=pd.Timestamp("2026-12-15T12:00:05Z").to_pydatetime(),
                refresh_calendar=False,
                skip_if_unchanged=True,
            )
            self.assertEqual(second.get("updated_at"), first_ts)

    def test_malformed_formed_at_preserves_intact_level_and_config_loaders_preserve_last_good_cache(self) -> None:
        from decimal import Decimal
        import sqlite3
        from unittest.mock import patch
        from app import experimental_flows as ef
        from app import liquidity_context as lc
        from app.paper_store import PaperStore
        from app.paper_trading import PaperPosition
        from scripts.backtest_live_parity import _resolve_db_carry_busy_until

        htf_df = pd.DataFrame({
            "datetime": pd.date_range("2026-12-10 00:00", periods=10, freq="1h", tz="UTC"),
            "open": [3700.0] * 10,
            "high": [3720.0] * 10,
            "low": [3680.0] * 10,
            "close": [3715.0] * 10,
        })
        with self.assertLogs("app.liquidity_context", level="WARNING") as cm_lc:
            is_intact = lc._is_level_intact_on_frame(3705.0, "sell", "not-a-valid-timestamp", htf_df)
        self.assertTrue(is_intact)
        self.assertTrue(any("formed_at" in msg for msg in cm_lc.output))

        cfg_json = Path(self.tmp.name) / "exp_ov.json"
        cfg_json.write_text(json.dumps({"X2": {"primary_rr": 1.75}}), encoding="utf-8")
        first_json = ef._load_legacy_json_flow_overrides(config_paths=(cfg_json,))
        self.assertEqual(first_json["X2"]["primary_rr"], 1.75)

        cfg_json.write_text("{corrupted_json", encoding="utf-8")
        with self.assertLogs("app.experimental_flows", level="ERROR"):
            second_json = ef._load_legacy_json_flow_overrides(config_paths=(cfg_json,))
        self.assertEqual(second_json["X2"]["primary_rr"], 1.75)

        db_file = Path(self.tmp.name) / "cfg_cache.sqlite3"
        store = PaperStore(db_file)
        store.initialize()
        store.save_experimental_flow_config("X3", {"primary_rr": 1.85})
        first_db = ef.read_db_flow_overrides_readonly(db_file)
        self.assertEqual(first_db["X3"]["primary_rr"], 1.85)

        conn = sqlite3.connect(str(db_file))
        try:
            conn.execute(
                "UPDATE experimental_flow_configs SET config_json = ? WHERE flow_id = 'X3'",
                ("{bad_row_json",),
            )
            conn.commit()
        finally:
            conn.close()
        with self.assertLogs("app.experimental_flows", level="ERROR"):
            second_db = ef.read_db_flow_overrides_readonly(db_file)
        self.assertEqual(second_db["X3"]["primary_rr"], 1.85)

        with patch("app.experimental_flows.sqlite3.connect", side_effect=sqlite3.OperationalError("database is locked")):
            with self.assertLogs("app.experimental_flows", level="ERROR"):
                locked_db = ef.read_db_flow_overrides_readonly(db_file)
        self.assertEqual(locked_db["X3"]["primary_rr"], 1.85)

        carry_dir = Path(self.tmp.name) / "carry_data"
        carry_dir.mkdir(parents=True, exist_ok=True)
        iso_x2 = carry_dir / "xau_x2_paper_trading.sqlite3"
        st_iso = PaperStore(iso_x2)
        st_iso.initialize()
        st_iso.open_position(
            PaperPosition(
                position_id="iso-carry-1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("3650.0"),
                stop_loss=Decimal("3640.0"),
                take_profit=Decimal("3668.0"),
                opened_at_msc=int(pd.Timestamp("2026-12-14T20:00:00Z").timestamp() * 1000),
                margin_used=Decimal("10.0"),
            ),
            origin="auto_x2",
        )
        busy_ts = _resolve_db_carry_busy_until(
            "XAUUSDc",
            "X2",
            pd.Timestamp("2026-12-14T21:00:00Z"),
            live_mode=True,
            data_dir=carry_dir,
        )
        self.assertEqual(busy_ts, pd.Timestamp("2099-12-31 00:00:00+00:00"))

    def test_adjust_tp_for_htf_barriers_rejects_nan_and_inf_atr(self) -> None:
        from decimal import Decimal
        from app import liquidity_context as lc
        from app.smc_strategy import LiquidityPool

        pool_sell = LiquidityPool(
            kind="pdh",
            price=3660.0,
            side="sell",
            formed_at=None,
            touch_count=1,
            tolerance=0.0,
            priority=1,
            tier="major",
            name="PDH",
            score=4.0,
            source_tf="1d",
        )
        pool_buy = LiquidityPool(
            kind="pdl",
            price=3640.0,
            side="buy",
            formed_at=None,
            touch_count=1,
            tolerance=0.0,
            priority=1,
            tier="major",
            name="PDL",
            score=4.0,
            source_tf="1d",
        )
        for bad_atr in (float("nan"), float("inf"), float("-inf"), -1.0, 0.0, None):
            tp_b = lc.adjust_tp_for_htf_barriers(
                "XAUUSDc",
                "buy",
                Decimal("3650.0"),
                Decimal("3670.0"),
                bad_atr,
                external_pools=[pool_sell],
            )
            self.assertEqual(tp_b, Decimal("3670.0"))
            tp_s = lc.adjust_tp_for_htf_barriers(
                "XAUUSDc",
                "sell",
                Decimal("3650.0"),
                Decimal("3630.0"),
                bad_atr,
                external_pools=[pool_buy],
            )
            self.assertEqual(tp_s, Decimal("3630.0"))


if __name__ == "__main__":
    unittest.main()
