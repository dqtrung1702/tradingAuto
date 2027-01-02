from dataclasses import replace
from decimal import Decimal
import unittest

try:
    from app import paper_trading
except ImportError:
    paper_trading = None


D = Decimal


def make_spec():
    assert paper_trading is not None
    return paper_trading.SymbolSpec(
        symbol="XAUUSDm",
        digits=2,
        tick_size=D("0.01"),
        volume_min=D("0.01"),
        volume_max=D("10"),
        volume_step=D("0.01"),
        contract_size=D("100"),
        currency_base="XAU",
        currency_profit="USD",
        currency_margin="USD",
        trade_calc_mode=2,
    )


def make_quote(bid="2000.00", ask="2000.50", time_msc=1, cursor="tick-1"):
    assert paper_trading is not None
    return paper_trading.Quote("XAUUSDm", time_msc, D(bid), D(ask), cursor)


class PaperTradingRuleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.assertIsNotNone(paper_trading, "paper trading domain module must exist")
        self.spec = make_spec()
        self.quote = make_quote()

    def test_buy_and_sell_use_executable_entry_quotes(self) -> None:
        self.assertEqual(paper_trading.entry_price("buy", self.quote), D("2000.50"))
        self.assertEqual(paper_trading.entry_price("sell", self.quote), D("2000.00"))

    def test_pnl_uses_executable_close_side(self) -> None:
        buy = paper_trading.PaperPosition(
            "buy-1", "XAUUSDm", "buy", D("0.10"), D("2000.50"), D("1999.00"),
            D("2002.00"), 1, D("100.025"),
        )
        sell = paper_trading.PaperPosition(
            "sell-1", "XAUUSDm", "sell", D("0.10"), D("2000.00"), D("2001.00"),
            D("1998.00"), 1, D("100"),
        )
        quote = make_quote(bid="2001.00", ask="2001.50", time_msc=2, cursor="tick-2")
        self.assertEqual(paper_trading.unrealized_pnl(buy, quote, self.spec, D("1")), D("5.000"))

        quote = make_quote(bid="1999.00", ask="1999.50", time_msc=3, cursor="tick-3")
        self.assertEqual(paper_trading.unrealized_pnl(sell, quote, self.spec, D("1")), D("5.000"))

    def test_valid_order_is_accepted(self) -> None:
        paper_trading.validate_open_order(
            "buy", D("0.10"), D("1999.00"), D("2002.00"), self.quote,
            self.spec, D("100.025"), D("1"),
        )

    def test_sl_tp_must_straddle_entry(self) -> None:
        invalid_orders = (
            ("buy", D("0.10"), D("2001.00"), D("2002.00")),
            ("sell", D("0.10"), D("1999.00"), D("1998.00")),
        )
        for side, volume, stop_loss, take_profit in invalid_orders:
            with self.subTest(side=side):
                with self.assertRaises(paper_trading.PaperTradingError):
                    paper_trading.validate_open_order(
                        side, volume, stop_loss, take_profit, self.quote, self.spec,
                        D("10000"), D("1"),
                    )

    def test_volume_must_match_symbol_step(self) -> None:
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.validate_open_order(
                "buy", D("0.015"), D("1999.00"), D("2002.00"), self.quote,
                self.spec, D("10000"), D("1"),
            )

    def test_prices_must_match_tick_size_and_digits(self) -> None:
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.validate_open_order(
                "buy", D("0.10"), D("1999.005"), D("2002.00"), self.quote,
                self.spec, D("10000"), D("1"),
            )

    def test_insufficient_margin_is_rejected(self) -> None:
        required = paper_trading.required_margin(
            self.spec, D("2000"), D("1"), D("200"), D("1"),
        )
        self.assertEqual(required, D("1000"))
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.validate_open_order(
                "buy", D("1"), D("1999.00"), D("2002.00"), self.quote,
                self.spec, D("999.99"), D("1"),
            )

    def test_unsupported_currency_conversion_is_rejected(self) -> None:
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.required_margin(
                self.spec, D("2000"), D("1"), D("200"), D("0"),
            )

    def test_unsupported_trade_calc_mode_is_rejected(self) -> None:
        unsupported = replace(self.spec, trade_calc_mode=99)
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.required_margin(
                unsupported, D("2000"), D("1"), D("200"), D("1"),
            )

    def test_invalid_or_crossed_quote_is_rejected(self) -> None:
        invalid_quotes = (
            make_quote(bid="0", ask="1"),
            make_quote(bid="-1", ask="1"),
            make_quote(bid="NaN", ask="1"),
            make_quote(bid="Infinity", ask="Infinity"),
            make_quote(bid="2", ask="1"),
        )
        for quote in invalid_quotes:
            with self.subTest(quote=quote):
                with self.assertRaises(paper_trading.PaperTradingError):
                    paper_trading.entry_price("buy", quote)

    def test_gap_exit_uses_first_observed_quote(self) -> None:
        position = paper_trading.PaperPosition(
            "buy-1", "XAUUSDm", "buy", D("0.10"), D("2000.50"), D("1999.00"),
            D("2002.00"), 1, D("100.025"),
        )
        gap_quote = make_quote(bid="1998.00", ask="1998.20", time_msc=2, cursor="tick-2")
        self.assertEqual(
            paper_trading.protective_exit(position, gap_quote),
            (D("1998.00"), "stop_loss"),
        )

    def test_sell_gap_exit_uses_first_observed_quote(self) -> None:
        position = paper_trading.PaperPosition(
            "sell-1", "XAUUSDm", "sell", D("0.10"), D("2000.00"), D("2001.00"),
            D("1998.00"), 1, D("100"),
        )
        gap_quote = make_quote(bid="2001.50", ask="2002.00", time_msc=2, cursor="tick-2")
        self.assertEqual(
            paper_trading.protective_exit(position, gap_quote),
            (D("2002.00"), "stop_loss"),
        )

    def test_paper_service_uses_risk_profile_be_offset_and_blocks_extension_at_macro_wall(self) -> None:
        import tempfile
        from pathlib import Path
        from types import SimpleNamespace
        from unittest.mock import MagicMock, patch
        import pandas as pd
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore

        btc_spec = paper_trading.SymbolSpec(
            symbol="BTCUSDc",
            digits=2,
            tick_size=D("0.01"),
            volume_min=D("0.01"),
            volume_max=D("100"),
            volume_step=D("0.01"),
            contract_size=D("0.01"),
            currency_base="BTC",
            currency_profit="USC",
            currency_margin="USC",
            trade_calc_mode=0,
        )
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "btc_b7_paper_trading.sqlite3")
            store.initialize(initial_balance=D("4000"), leverage=500)
            md = MagicMock()
            md.settings = SimpleNamespace(symbol="BTCUSDc", ohlcv_dir=str(Path(tmp) / "ohlcv"), protect_manual_positions=False)
            svc = PaperTradingService(store, md, isolated_paper_label="B7")
            svc._specs["btcusdc"] = btc_spec
            svc.recovery_complete = True

            pos = paper_trading.PaperPosition(
                position_id="b7-pos-1",
                symbol="BTCUSDc",
                side="buy",
                volume=D("19.42"),
                entry_price=D("47577.15"),
                stop_loss=D("47167.91"),
                take_profit=D("48287.91"),
                opened_at_msc=1_797_180_301_000,
                margin_used=D("18.48"),
            )
            store.open_position(pos, cursor='{"time_msc":1797180301000}', origin="auto_smc")

            q_be = paper_trading.Quote(
                "BTCUSDc", 1_797_185_000_000, D("48080.00"), D("48086.40"), '{"time_msc":1797185000000}'
            )
            with patch.object(svc, "_notify_break_even"):
                svc.process_tick(q_be)
            updated_be = store.get_open_positions()[0]
            self.assertEqual(updated_be.stop_loss, D("47602.15"))

            rows = []
            for i in range(16):
                o = 47600.0 + i * 25.0
                c, h, l = o + 30.0, o + 35.0, o - 5.0
                if i == 15:
                    o, c, h, l = 47980.0, 48210.0, 48215.0, 47975.0
                rows.append({
                    "datetime": pd.Timestamp("2026-12-13 17:00:00+00:00") + pd.Timedelta(minutes=15 * i),
                    "open": o, "high": h, "low": l, "close": c,
                })
            svc._cached_15m_frames["btcusdc:15min"] = (9999999999.0, pd.DataFrame(rows))
            pmh_pool = SimpleNamespace(price=48295.0, side="sell", kind="pmh")
            q_near_tp = paper_trading.Quote(
                "BTCUSDc", 1_797_190_000_000, D("48210.00"), D("48216.40"), '{"time_msc":1797190000000}'
            )
            with (
                patch("app.liquidity_context.get_external_liquidity_pools", return_value=[pmh_pool]),
                patch("app.notifier.notify_defensive_profit_lock") as mock_def_notify,
            ):
                svc.process_tick(q_near_tp)
                after_wall = store.get_open_positions()[0]
                self.assertEqual(after_wall.take_profit, D("48287.91"))
                self.assertGreater(after_wall.stop_loss, D("47602.15"))
                self.assertEqual(mock_def_notify.call_count, 1)

                q_near_tp_2 = paper_trading.Quote(
                    "BTCUSDc", 1_797_190_020_000, D("48215.00"), D("48221.40"), '{"time_msc":1797190020000}'
                )
                svc.process_tick(q_near_tp_2)
                self.assertEqual(mock_def_notify.call_count, 1)

    def test_closed_bar_momentum_filter_and_lifecycle_parity_contract_with_backtest(self) -> None:
        from pathlib import Path
        import tempfile
        from types import SimpleNamespace
        from unittest.mock import MagicMock, patch
        import numpy as np
        import pandas as pd
        from app.ohlcv_store import ParquetOHLCVStore
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore
        from app.smc_risk import classify_close_outcome
        from scripts.backtest_live_parity import SymbolPriceStream, _sim_forward_live_parity

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            ohlcv_dir = tmp_path / "ohlcv"
            ticks_dir = tmp_path / "ticks"
            db_path = tmp_path / "e3_contract.sqlite3"

            ohlcv_store = ParquetOHLCVStore(str(ohlcv_dir))
            base_dt = pd.Timestamp("2026-12-16 08:00:00+00:00")
            rows_15m = []
            for idx in range(18):
                bar_dt = base_dt + pd.Timedelta(minutes=15 * idx)
                o_px = 1.07350 - idx * 0.00010
                c_px = o_px - 0.00014
                h_px = o_px + 0.00002
                l_px = c_px - 0.00002
                if idx == 16:
                    o_px, c_px, h_px, l_px = 1.07060, 1.06972, 1.07062, 1.06970
                if idx == 17:
                    o_px, c_px, h_px, l_px = 1.06972, 1.07040, 1.07055, 1.06966
                rows_15m.append({"datetime": bar_dt, "open": o_px, "high": h_px, "low": l_px, "close": c_px})
            df_15m = pd.DataFrame(rows_15m)
            ohlcv_store.save_frame("15min", "EURUSDc", df_15m)

            store = PaperStore(db_path)
            store.initialize(initial_balance=D("4000"), leverage=500)
            spec_eur = paper_trading.SymbolSpec(
                symbol="EURUSDc",
                digits=5,
                tick_size=D("0.00001"),
                volume_min=D("0.01"),
                volume_max=D("100.0"),
                volume_step=D("0.01"),
                contract_size=D("100000"),
                currency_base="EUR",
                currency_profit="USD",
                currency_margin="EUR",
                trade_calc_mode=paper_trading.TRADE_CALC_MODE_FOREX,
            )
            md = MagicMock()
            md.settings = SimpleNamespace(symbol="EURUSDc", ohlcv_dir=str(ohlcv_dir), parquet_dir=str(ticks_dir))
            md.list_symbols_sync.return_value = [spec_eur]
            md.get_symbol_spec_sync.return_value = spec_eur

            svc = PaperTradingService(store, md, isolated_paper_label="E3")
            svc._specs = {"eurusdc": spec_eur}
            svc._selected_symbol = "EURUSDc"
            svc.recovery_complete = True

            t_open_ms = int(pd.Timestamp("2026-12-16 10:30:02+00:00").timestamp() * 1000)
            t_be_ms = int(pd.Timestamp("2026-12-16 11:20:00+00:00").timestamp() * 1000)
            t_near_ms = int(pd.Timestamp("2026-12-16 12:17:05+00:00").timestamp() * 1000)
            t_trail_ms = int(pd.Timestamp("2026-12-16 12:25:00+00:00").timestamp() * 1000)

            sliced = svc._get_paper_momentum_frame("EURUSDc", origin="auto_e3", ref_time_msc=t_near_ms)
            self.assertIsNotNone(sliced)
            self.assertEqual(pd.Timestamp(sliced["datetime"].iloc[-1]), pd.Timestamp("2026-12-16 12:00:00+00:00"))

            pos = paper_trading.PaperPosition(
                position_id="e3-contract-pos-1",
                symbol="EURUSDc",
                side="sell",
                volume=D("0.50"),
                entry_price=D("1.07157"),
                stop_loss=D("1.07295"),
                take_profit=D("1.06965"),
                opened_at_msc=t_open_ms,
                margin_used=D("10.0"),
            )
            store.open_position(pos, cursor=f'{{"time_msc":{t_open_ms}}}', origin="auto_e3")

            tick_seq = [
                (t_open_ms + 1_000, D("1.07149"), D("1.07157")),
                (t_be_ms, D("1.06982"), D("1.06990")),
                (t_near_ms, D("1.06960"), D("1.06968")),
                (t_trail_ms, D("1.07080"), D("1.07088")),
            ]
            with (
                patch("app.liquidity_context.get_external_liquidity_pools", return_value=[]),
                patch.object(svc, "_notify_break_even"),
                patch("app.notifier.notify_tp_extended"),
                patch.object(svc, "_notify_position_closed"),
            ):
                for ts_ms, b_px, a_px in tick_seq:
                    svc.process_tick(paper_trading.Quote("EURUSDc", ts_ms, b_px, a_px, f'{{"t":{ts_ms}}}'))

            self.assertEqual(len(store.get_open_positions()), 0)
            closed_paper = store.get_history()[0]
            paper_sem = classify_close_outcome(
                closed_paper.reason,
                closed_paper.realized_pnl,
                side=closed_paper.position.side,
                entry_price=closed_paper.position.entry_price,
                stop_loss=closed_paper.position.stop_loss,
                symbol="EURUSDc",
            )
            self.assertEqual(paper_sem, "trailing_profit")

            sym_ticks_dir = ticks_dir / "EURUSDc"
            sym_ticks_dir.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(
                [{"time_msc": ts_ms, "bid": float(b_px), "ask": float(a_px)} for ts_ms, b_px, a_px in tick_seq]
            ).to_parquet(sym_ticks_dir / "20261216.parquet", index=False)

            f15_clean = df_15m.iloc[:17].copy().reset_index(drop=True)
            f15_msc = ((pd.to_datetime(f15_clean["datetime"], utc=True) + pd.Timedelta(minutes=15)).dt.as_unit("ns").astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
            stream = SymbolPriceStream("EURUSDc", {"15min": f15_clean}, pd.Timestamp("2026-12-16 08:00:00+00:00"), ticks_dir)
            bt_sim = _sim_forward_live_parity(
                "EURUSDc",
                stream,
                t_open_ms,
                "sell",
                1.07157,
                1.07295,
                1.06965,
                0.00138,
                D("0.50"),
                momentum_df=f15_clean,
                momentum_close_msc=f15_msc,
                opposing_walls=[],
                news_windows_msc=[],
            )
            self.assertEqual(bt_sim["outcome"], "TRAIL")
            self.assertIn("BE1.2R", bt_sim["lifecycle_note"])
            self.assertIn("Part50%", bt_sim["lifecycle_note"])
            self.assertIn("Ext1", bt_sim["lifecycle_note"])
            self.assertAlmostEqual(float(closed_paper.position.stop_loss), bt_sim["final_sl"], places=5)
            self.assertAlmostEqual(float(closed_paper.position.take_profit), bt_sim["final_tp"], places=5)

    def test_paper_lot_sizing_matches_live_cent_and_backtest_parity(self) -> None:
        from pathlib import Path
        import tempfile
        from types import SimpleNamespace
        from unittest.mock import MagicMock
        from app.configs import FLOW_PAPER_INITIAL_BALANCE, TRADE_RISK_FRACTION
        from app.experimental_flows import ExperimentalFlowConfig
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore
        from app.smc_risk import size_volume_for_risk
        from scripts.backtest_live_parity import _estimate_position_volume

        self.assertEqual(FLOW_PAPER_INITIAL_BALANCE, 40.0)
        self.assertEqual(ExperimentalFlowConfig(flow_id="X9", name="X9", poi_kind="unicorn").initial_balance, 40.0)

        xau_spec = paper_trading.SymbolSpec(
            symbol="XAUUSDc",
            digits=2,
            tick_size=D("0.01"),
            volume_min=D("0.01"),
            volume_max=D("100.0"),
            volume_step=D("0.01"),
            contract_size=D("1.0"),
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=paper_trading.TRADE_CALC_MODE_CFD,
        )
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "xau_paper.sqlite3")
            store.initialize(initial_balance=D(str(FLOW_PAPER_INITIAL_BALANCE)), leverage=500)
            q = paper_trading.Quote(
                "XAUUSDc", 1_797_185_000_000, D("3641.50"), D("3641.70"), '{"time_msc":1797185000000}'
            )
            md = MagicMock()
            md.connected = True
            md.settings = SimpleNamespace(symbol="XAUUSDc", ohlcv_dir=tmp, parquet_dir=tmp, protect_manual_positions=False)
            md.get_symbols.return_value = [xau_spec]
            md.get_latest_quote.return_value = q
            md.get_quote_age_seconds.return_value = 0.5
            svc = PaperTradingService(store, md, isolated_paper_label="X9")
            svc._specs = {"xauusdc": xau_spec}
            svc._selected_symbol = "XAUUSDc"
            svc.recovery_complete = True
            svc.save_auto_state = MagicMock()
            svc._require_daily_loss_allowed = MagicMock()
            pos = svc.open_position_with_risk("XAUUSDc", "sell", D("3652.70"), D("3623.70"))

            live_cent_vol = size_volume_for_risk(
                "sell", D("3641.50"), D("3652.70"), D("4000.0") / D("100"),
                TRADE_RISK_FRACTION, xau_spec, D("1"),
            )
            self.assertEqual(pos.volume, live_cent_vol)
            self.assertEqual(pos.volume, D("0.07"))

            bt_paper_vol = _estimate_position_volume("XAUUSDc", "sell", 3641.50, 3652.70, live_cent_mode=False)
            bt_live_vol = _estimate_position_volume("XAUUSDc", "sell", 3641.50, 3652.70, live_cent_mode=True)
            self.assertEqual(bt_paper_vol, bt_live_vol)
            self.assertEqual(bt_paper_vol, D("0.07"))

    def test_paper_usc_account_currency_sizing_and_pnl_match_usd(self) -> None:
        from pathlib import Path
        import tempfile
        from types import SimpleNamespace
        from unittest.mock import MagicMock
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore

        xau_spec = paper_trading.SymbolSpec(
            symbol="XAUUSDc",
            digits=2,
            tick_size=D("0.01"),
            volume_min=D("0.01"),
            volume_max=D("100.0"),
            volume_step=D("0.01"),
            contract_size=D("1.0"),
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=paper_trading.TRADE_CALC_MODE_CFD,
        )
        with tempfile.TemporaryDirectory() as tmp:
            usd_store = PaperStore(Path(tmp) / "usd.sqlite3")
            usd_store.initialize(initial_balance=D("40.0"), leverage=500)
            usc_store = PaperStore(Path(tmp) / "usc.sqlite3")
            usc_store.initialize(initial_balance=D("4000.0"), leverage=500)

            q = paper_trading.Quote(
                "XAUUSDc", 1_797_185_000_000, D("3641.50"), D("3641.70"), '{"time_msc":1797185000000}'
            )
            md = MagicMock()
            md.connected = True
            md.settings = SimpleNamespace(symbol="XAUUSDc", ohlcv_dir=tmp, parquet_dir=tmp, protect_manual_positions=False)
            md.get_symbols.return_value = [xau_spec]
            md.get_latest_quote.return_value = q
            md.get_quote_age_seconds.return_value = 0.5

            usd_svc = PaperTradingService(usd_store, md, isolated_paper_label="X9_USD", account_currency="USD")
            usc_svc = PaperTradingService(usc_store, md, isolated_paper_label="X9_USC", account_currency="USC")
            for svc in (usd_svc, usc_svc):
                svc._specs = {"xauusdc": xau_spec}
                svc._selected_symbol = "XAUUSDc"
                svc.recovery_complete = True
                svc.save_auto_state = MagicMock()
                svc._require_daily_loss_allowed = MagicMock()

            pos_usd = usd_svc.open_position_with_risk("XAUUSDc", "sell", D("3652.70"), D("3623.70"))
            pos_usc = usc_svc.open_position_with_risk("XAUUSDc", "sell", D("3652.70"), D("3623.70"))

            self.assertEqual(pos_usd.volume, D("0.07"))
            self.assertEqual(pos_usc.volume, D("0.07"))
            self.assertEqual(pos_usc.margin_used, pos_usd.margin_used * D("100"))

            q_tp = paper_trading.Quote(
                "XAUUSDc", 1_797_185_060_000, D("3623.50"), D("3623.70"), '{"time_msc":1797185060000}'
            )
            md.get_latest_quote.return_value = q_tp
            usd_svc.process_tick(q_tp)
            usc_svc.process_tick(q_tp)

            t_usd = usd_store.get_history(limit=1)[0]
            t_usc = usc_store.get_history(limit=1)[0]
            self.assertEqual(t_usc.realized_pnl, t_usd.realized_pnl * D("100"))
            self.assertEqual(usc_store.get_account().balance, usd_store.get_account().balance * D("100"))
            self.assertEqual(usc_svc.status()["account_currency"], "USC")

    def test_fresh_quote_snaps_float_artifact_price_for_paper_order(self) -> None:
        from pathlib import Path
        import tempfile
        from types import SimpleNamespace
        from unittest.mock import MagicMock
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore

        gbp_spec = paper_trading.SymbolSpec(
            symbol="GBPUSDc",
            digits=5,
            tick_size=D("0.00001"),
            volume_min=D("0.01"),
            volume_max=D("100.0"),
            volume_step=D("0.01"),
            contract_size=D("1000.0"),
            currency_base="GBP",
            currency_profit="USD",
            currency_margin="GBP",
            trade_calc_mode=paper_trading.TRADE_CALC_MODE_FOREX,
        )
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "g2.sqlite3")
            store.initialize(initial_balance=D("4000.0"), leverage=500)
            q_dirty = paper_trading.Quote(
                "GBPUSDc",
                1_798_614_902_000,
                D("1.2720500000000001"),
                D("1.2721900000000002"),
                '{"time_msc":1798614902000}',
            )
            md = MagicMock()
            md.connected = True
            md.settings = SimpleNamespace(symbol="GBPUSDc", ohlcv_dir=tmp, parquet_dir=tmp, protect_manual_positions=False)
            md.get_symbols.return_value = [gbp_spec]
            md.get_latest_quote.return_value = q_dirty
            md.get_quote_age_seconds.return_value = 0.2

            svc = PaperTradingService(store, md, isolated_paper_label="G2", account_currency="USC")
            svc._specs = {"gbpusdc": gbp_spec}
            svc._selected_symbol = "GBPUSDc"
            svc.recovery_complete = True
            svc.save_auto_state = MagicMock()
            svc._require_daily_loss_allowed = MagicMock()

            pos = svc.open_position_with_risk("GBPUSDc", "sell", D("1.27365"), D("1.26981"), origin="auto_g2")
            self.assertEqual(pos.entry_price, D("1.27205"))
            self.assertEqual(pos.stop_loss, D("1.27365"))
            self.assertEqual(pos.take_profit, D("1.26981"))


if __name__ == "__main__":
    unittest.main()
