from __future__ import annotations

from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.bridge_api import BridgeParamUpdateRequest, bridge_update_smc_params
from app.config import Settings
from app.config_ledger import (
    append_config_ledger_entry,
    read_config_ledger,
    reconstruct_pit_config_at_msc,
)
from app.configs.strategy_constants import BUILDER_VERSION, TIMEFRAME_PRESETS
from app.configs.symbol_specs import CENT_SYMBOL_SPECS
from app.experimental_flows import (
    ExperimentalFlowManager,
    ExperimentalFlowRunner,
    resolve_effective_flow_configs,
)
from app.liquidity_context import TieredDOLResult
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_api import PaperTradingService
from app.paper_store import PaperStore
from app.paper_trading import (
    PaperPosition,
    PaperTrade,
    PaperTradingError,
    Quote,
    SymbolSpec,
)
from app.routine_state import (
    compute_group_stats,
    discover_peer_flows_readonly,
    evaluate_promotion_gate,
    load_closed_trades_readonly,
)
from app.smc_risk import classify_close_outcome
from app.smc_strategy import (
    ContextGateDecision,
    EnrichedPOI,
    SMCZone,
)
from app.trading_report import build_symbol_trading_report
import app.tuning_journal as tuning_journal
from app.vector_core.market_tensor import MmapBundle, PriceStreamTensor
from scripts.backtest_live_parity import (
    SymbolPriceStream,
    _resolve_db_carry_sl_cooldowns,
)
import monthly_strategy_audit as msa
import tuning_build_dataset as tbd
import tuning_common as tc
import tuning_report as tr
import update_smc_params as usp
from tools import agent_bus
from tools import parity_drift_audit as pda
from tests.flow_test_support import create_isolated_experimental_flow_manager


def _make_spec(symbol: str) -> SymbolSpec:
    raw = CENT_SYMBOL_SPECS[symbol]
    return SymbolSpec(
        symbol=raw["name"],
        digits=int(raw["digits"]),
        tick_size=Decimal(str(raw["trade_tick_size"])),
        volume_min=Decimal(str(raw["volume_min"])),
        volume_max=Decimal(str(raw["volume_max"])),
        volume_step=Decimal(str(raw["volume_step"])),
        contract_size=Decimal(str(raw["trade_contract_size"])),
        currency_base=str(raw["currency_base"]),
        currency_profit=str(raw["currency_profit"]),
        currency_margin=str(raw["currency_margin"]),
        trade_calc_mode=int(raw.get("trade_calc_mode", 0)),
    )


def _ts_msc(iso_utc: str) -> int:
    s = iso_utc[:-1] + "+00:00" if iso_utc.endswith("Z") else iso_utc
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp() * 1000)


def _build_synthetic_ohlcv(
    start_iso: str = "2026-11-10T00:00:00Z",
    periods: int = 1600,
    trig_freq: str = "15min",
    setup_freq: str = "1h",
    macro_freq: str = "4h",
    base_px: float = 3500.0,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    rng = np.random.default_rng(19)
    idx_t = pd.date_range(start_iso, periods=periods, freq=trig_freq, tz="UTC")
    drift = rng.normal(0.0, 2.8, len(idx_t)) + 0.9 * np.sin(np.arange(len(idx_t)) / 140.0)
    close = base_px + np.cumsum(drift)
    open_ = np.r_[close[0], close[:-1]]
    high = np.maximum(open_, close) + rng.uniform(0.6, 3.2, len(idx_t))
    low = np.minimum(open_, close) - rng.uniform(0.6, 3.2, len(idx_t))
    df_t = pd.DataFrame(
        {
            "datetime": idx_t,
            "open": open_,
            "high": high,
            "low": low,
            "close": close,
            "volume": 120.0,
        }
    )
    agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    df_s = df_t.set_index("datetime").resample(setup_freq).agg(agg).dropna().reset_index()
    df_m = df_t.set_index("datetime").resample(macro_freq).agg(agg).dropna().reset_index()
    return df_t, df_s, df_m


class Wave2CrossQAVerificationTests(unittest.TestCase):
    def test_01_bridge_l2_ledger_to_pit_reconstruct_and_parity_drift_audit_migration(self) -> None:
        self.assertEqual(BUILDER_VERSION, 33)
        self.assertEqual(tc.BUILDER_VERSION, 33)
        for preset_key in ("3m_9m_45m", "15m_1h_2h", "30m_1h_4h"):
            self.assertIn(preset_key, TIMEFRAME_PRESETS)

        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            data_dir = ws / "data"
            cfg_dir = ws / "configs"
            (data_dir / "tuning").mkdir(parents=True, exist_ok=True)
            (data_dir / "agent_bus").mkdir(parents=True, exist_ok=True)
            cfg_dir.mkdir(parents=True, exist_ok=True)
            seed_src = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
            (cfg_dir / "flows_seed.json").write_text(json.dumps(seed_src), encoding="utf-8")

            main_db = data_dir / "paper_trading.sqlite3"
            store = PaperStore(main_db)
            store.initialize(Decimal("40.00"))

            t_legacy_mig = datetime(2026, 12, 24, 6, 0, 0, tzinfo=timezone.utc)
            ledger_path = data_dir / "tuning" / "config_ledger.jsonl"
            append_config_ledger_entry(
                flow_id="X5",
                symbol="XAUUSDc",
                actor="legacy_l2_bridge",
                old_cfg={
                    "l2_buffer_atr_mult": 0.45,
                    "l2_primary_rr": 1.5,
                    "l2_min_opposing_rr": 1.1,
                    "l2_swing_left": 2,
                    "l2_timeframe_preset": "5m_15m_1h",
                },
                new_cfg={
                    "l2_buffer_atr_mult": 0.70,
                    "l2_primary_rr": 1.8,
                    "l2_min_opposing_rr": 1.3,
                    "l2_swing_left": 3,
                    "l2_timeframe_preset": "15m_1h_4h",
                },
                ledger_path=ledger_path,
                now_utc=t_legacy_mig,
            )

            fake_req = MagicMock()
            fake_req.app.state = SimpleNamespace(
                paper_store=store,
                root_dir=ws,
                smc_auto_engine=None,
                experimental_flow_manager=None,
            )
            fake_req.client = SimpleNamespace(host="127.0.0.1")
            fake_req.headers = {}
            payload_req = BridgeParamUpdateRequest(
                symbol="XAUUSDc",
                l2_buffer_atr_mult=0.88,
                l2_primary_rr=2.0,
                log_cooldown=True,
            )
            with patch("app.bridge_api.verify_bridge_access", return_value=None):
                res_bridge = bridge_update_smc_params(payload_req, fake_req)
            self.assertTrue(res_bridge["ok"])

            ledger_rows = read_config_ledger(ledger_path)
            self.assertGreaterEqual(len(ledger_rows), 2)

            cur_x5 = asdict(
                replace(
                    cfgs["X5"],
                    buffer_atr_mult=0.88,
                    primary_rr=2.0,
                    min_opposing_rr=1.3,
                    swing_left=3,
                )
            )
            pit_before_legacy = reconstruct_pit_config_at_msc(
                cur_x5,
                ledger_rows,
                int((t_legacy_mig - timedelta(minutes=30)).timestamp() * 1000),
                flow_id="X5",
            )
            self.assertAlmostEqual(float(pit_before_legacy["buffer_atr_mult"]), 0.45, places=4)
            self.assertAlmostEqual(float(pit_before_legacy["primary_rr"]), 1.5, places=4)
            self.assertAlmostEqual(float(pit_before_legacy["min_opposing_rr"]), 1.1, places=4)
            self.assertEqual(int(pit_before_legacy["swing_left"]), 2)
            self.assertNotIn("l2_timeframe_preset", pit_before_legacy)
            self.assertNotIn("l2_buffer_atr_mult", pit_before_legacy)

            manifest = {
                "generated_at_utc": (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
                "start_utc": "2026-12-23T00:00:00+00:00",
                "end_utc": (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
                "config_snapshot": {"experimental_flows": {"X5": cur_x5}},
                "flows": {},
                "trades": [],
            }
            pre_mig_trade = {
                "record_type": "CLOSED",
                "db_file": "data/paper_trading.sqlite3",
                "position_id": "POS_X5_PRE_LEDGER",
                "flow_id": "X5",
                "origin": "auto_x5",
                "symbol": "XAUUSDc",
                "side": "buy",
                "volume": 0.05,
                "entry": 3600.0,
                "initial_sl": 3590.0,
                "final_sl": 3590.0,
                "initial_tp": 3615.0,
                "final_tp": 3615.0,
                "exit_px": 3615.0,
                "opened_at_msc": _ts_msc("2026-12-24T04:00:00+00:00"),
                "opened_utc": "2026-12-24T04:00:00+00:00",
                "closed_at_msc": _ts_msc("2026-12-24T05:00:00+00:00"),
                "closed_utc": "2026-12-24T05:00:00+00:00",
                "pnl": 0.75,
                "outcome": "TP",
            }
            drift_rep = pda.classify_parity_drift(
                manifest,
                [pre_mig_trade],
                root_dir=ws,
                data_dir=data_dir,
            )
            self.assertEqual(drift_rep["summary"]["counts"]["LOGIC_PARITY_ALERT"], 0)
            self.assertEqual(drift_rep["status"], "PASS")
            self.assertEqual(drift_rep["items"][0]["sub_category"], "DB_ONLY_CONFIG_MIGRATED")

    def test_02_legacy_usc_db_migration_offline_paper_service_promotion_and_report_no_100x(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            data_dir = ws / "data"
            cfg_dir = ws / "configs"
            data_dir.mkdir(parents=True, exist_ok=True)
            cfg_dir.mkdir(parents=True, exist_ok=True)
            b2_db = data_dir / "btc_b2_paper_trading.sqlite3"

            raw_conn = sqlite3.connect(b2_db)
            raw_conn.execute(
                "CREATE TABLE paper_account ("
                "id INTEGER PRIMARY KEY CHECK (id = 1), "
                "balance TEXT NOT NULL, "
                "leverage TEXT NOT NULL)"
            )
            raw_conn.execute(
                "INSERT INTO paper_account (id, balance, leverage) VALUES (1, '4000.00', '500')"
            )
            raw_conn.commit()
            raw_conn.close()

            store = PaperStore(b2_db)
            store.initialize(Decimal("40.00"))
            self.assertEqual(store.get_account().currency, "USC")

            md_offline = SimpleNamespace(
                connected=False,
                settings=SimpleNamespace(
                    symbol="BTCUSDc",
                    parquet_dir=str(data_dir / "ticks"),
                    ohlcv_dir=str(data_dir / "ohlcv"),
                ),
            )
            svc = PaperTradingService(
                store=store,
                market_data=md_offline,
                isolated_paper_label="B2",
            )
            self.assertEqual(svc.account_currency, "USC")

            spec_btc = _make_spec("BTCUSDc")
            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000) - 3_600_000
            cur_q = {
                "q": Quote(
                    symbol="BTCUSDc",
                    time_msc=now_ms,
                    bid=Decimal("90000.00"),
                    ask=Decimal("90010.00"),
                    cursor="{}",
                )
            }
            md_online = SimpleNamespace(
                connected=True,
                settings=md_offline.settings,
                get_symbols=lambda: [spec_btc],
                list_symbols_sync=lambda: [spec_btc],
                get_symbol_spec_sync=lambda sym: spec_btc,
                get_latest_quote=lambda sym: cur_q["q"],
                get_quote_age_seconds=lambda sym: 0.2,
            )
            svc.market_data = md_online
            svc._specs = {"btcusdc": spec_btc}
            svc.recovery_complete = True
            svc.bypass_daily_loss = True

            for idx in range(16):
                t_open = now_ms + idx * 120_000
                cur_q["q"] = Quote(
                    symbol="BTCUSDc",
                    time_msc=t_open,
                    bid=Decimal("90000.00"),
                    ask=Decimal("90010.00"),
                    cursor=f'{{"t":{t_open}}}',
                )
                pos = svc.open_position_with_risk(
                    symbol="BTCUSDc",
                    side="buy",
                    stop_loss=Decimal("89510.00"),
                    take_profit=Decimal("90810.00"),
                    origin="auto_b2",
                )
                self.assertLessEqual(float(pos.volume), 0.25)
                is_win = (idx % 4) != 0
                exit_bid = Decimal("90850.00") if is_win else Decimal("89490.00")
                q_close = Quote(
                    symbol="BTCUSDc",
                    time_msc=t_open + 60_000,
                    bid=exit_bid,
                    ask=exit_bid + Decimal("10.00"),
                    cursor=f'{{"t":{t_open + 60_000}}}',
                )
                with patch.object(svc, "_notify_position_closed"):
                    svc.process_tick(q_close)

            trades = load_closed_trades_readonly(b2_db, cutoff_msc=0)
            self.assertEqual(len(trades), 16)
            for t_row in trades:
                self.assertEqual(t_row["pnl_currency"], "USC")
                self.assertLess(abs(t_row["pnl_usd"]), 5.0)
                self.assertAlmostEqual(t_row["pnl_usc"], t_row["pnl_usd"] * 100.0, places=3)

            st_paper = compute_group_stats(trades)
            self.assertAlmostEqual(st_paper["net_usc"], st_paper["net_usd"] * 100.0, delta=0.6)
            self.assertAlmostEqual(st_paper["net_usc"], sum(t["pnl_usc"] for t in trades), delta=0.15)
            gate = evaluate_promotion_gate("PAPER", {}, st_paper, initial_balance_usc=4000.0)
            self.assertEqual(gate["verdict"], "PROMOTE_TO_LIVE")

            seed_min = {
                "B2": {
                    **json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))["B2"],
                    "initial_balance": 40.0,
                    "live_mode": False,
                }
            }
            (cfg_dir / "flows_seed.json").write_text(json.dumps(seed_min), encoding="utf-8")
            rep = build_symbol_trading_report("BTCUSDc", period="7d", data_dir=data_dir)
            self.assertAlmostEqual(float(rep["paper_summary"]["net_pnl"]), st_paper["net_usd"], delta=0.03)

    def test_03_regression_flows_seed_4000_initial_balance_100x_double_mult_and_fresh_db_currency(self) -> None:
        seed_src = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            data_dir = ws / "data"
            cfg_dir = ws / "configs"
            data_dir.mkdir(parents=True, exist_ok=True)
            cfg_dir.mkdir(parents=True, exist_ok=True)
            (cfg_dir / "flows_seed.json").write_text(json.dumps(seed_src), encoding="utf-8")
            main_db = data_dir / "paper_trading.sqlite3"
            PaperStore(main_db).initialize(Decimal("40.00"))

            peers = {
                p["flow_id"]: p
                for p in discover_peer_flows_readonly(root_dir=ws, live_db_path=main_db)
            }
            self.assertIn("B2", peers)
            self.assertIn("X6", peers)
            for fid_chk in ("X1", "X2", "X6", "B1", "B2", "E2", "G2", "J1", "O1", "T1"):
                self.assertAlmostEqual(
                    float(peers[fid_chk]["initial_balance_usc"]),
                    4000.0,
                    places=1,
                    msg=f"Flow {fid_chk} initial_balance_usc was double-multiplied 100x: {peers[fid_chk]['initial_balance_usc']}",
                )

            bad_dd_paper_stats = {
                "n": 18,
                "pf": 1.45,
                "net_usd": 6.0,
                "net_usc": 600.0,
                "max_dd_usd": 12.0,
                "sl_cnt": 7,
            }
            gate_b2 = evaluate_promotion_gate(
                "PAPER",
                {},
                bad_dd_paper_stats,
                initial_balance_usc=float(peers["B2"]["initial_balance_usc"]),
            )
            self.assertEqual(gate_b2["verdict"], "KEEP_IN_PAPER")

            eff_cfgs = {
                c.flow_id: c
                for c in resolve_effective_flow_configs(db_path=main_db, root_dir=ws)
            }
            b2_fresh_db = data_dir / "fresh_b2_paper_trading.sqlite3"
            b2_cfg = replace(eff_cfgs["B2"], db_path=str(b2_fresh_db), live_mode=False)
            md_stub = SimpleNamespace(
                connected=False,
                settings=SimpleNamespace(
                    symbol="BTCUSDc",
                    parquet_dir=str(data_dir / "ticks"),
                    ohlcv_dir=str(data_dir / "ohlcv"),
                ),
            )
            runner_b2 = ExperimentalFlowRunner(
                config=b2_cfg,
                market_data=md_stub,
                settings=Settings(paper_db_path=str(main_db)),
                journal_path=data_dir / "j.jsonl",
            )
            acct_b2 = runner_b2.store.get_account()
            eq_usd_b2 = (
                float(acct_b2.balance) / 100.0
                if acct_b2.currency == "USC"
                else float(acct_b2.balance)
            )
            self.assertAlmostEqual(eq_usd_b2, 40.0, places=2)

    def test_04_regression_legacy_100x_lot_usc_isolated_paper_trade_normalization(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            iso_db = Path(td) / "btc_b1_paper_trading.sqlite3"
            st = PaperStore(iso_db)
            st.initialize(Decimal("4690.67"), currency="USC")
            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

            p_epoch1_100x_lot = PaperPosition(
                position_id="p_legacy_100x_lot",
                symbol="BTCUSDc",
                side="buy",
                volume=Decimal("19.04"),
                entry_price=Decimal("48052.57"),
                stop_loss=Decimal("47629.56"),
                take_profit=Decimal("48898.59"),
                opened_at_msc=now_ms - 300_000,
                margin_used=Decimal("182.98"),
            )
            st.open_position(p_epoch1_100x_lot, cursor="{}", origin="auto_b1")
            st.close_position(
                "p_legacy_100x_lot",
                PaperTrade(
                    position=p_epoch1_100x_lot,
                    exit_price=Decimal("47629.56"),
                    closed_at_msc=now_ms - 240_000,
                    reason="stop_loss",
                    realized_pnl=Decimal("-80.541104"),
                ),
                pnl_currency=None,
            )

            p_epoch2_normal_usd = PaperPosition(
                position_id="p_dec22_normal_usd",
                symbol="BTCUSDc",
                side="sell",
                volume=Decimal("0.17"),
                entry_price=Decimal("45568.54"),
                stop_loss=Decimal("45900.00"),
                take_profit=Decimal("44920.57"),
                opened_at_msc=now_ms - 180_000,
                margin_used=Decimal("1.55"),
            )
            st.open_position(p_epoch2_normal_usd, cursor="{}", origin="auto_b1")
            st.close_position(
                "p_dec22_normal_usd",
                PaperTrade(
                    position=p_epoch2_normal_usd,
                    exit_price=Decimal("44920.57"),
                    closed_at_msc=now_ms - 120_000,
                    reason="take_profit",
                    realized_pnl=Decimal("1.101549"),
                ),
                pnl_currency=None,
            )

            p_epoch3_usc = PaperPosition(
                position_id="p_post_fix_usc",
                symbol="BTCUSDc",
                side="sell",
                volume=Decimal("0.13"),
                entry_price=Decimal("48229.19"),
                stop_loss=Decimal("49007.02"),
                take_profit=Decimal("46900.00"),
                opened_at_msc=now_ms - 90_000,
                margin_used=Decimal("1.25"),
            )
            st.open_position(p_epoch3_usc, cursor="{}", origin="auto_b1")
            st.close_position(
                "p_post_fix_usc",
                PaperTrade(
                    position=p_epoch3_usc,
                    exit_price=Decimal("49007.02"),
                    closed_at_msc=now_ms - 30_000,
                    reason="stop_loss",
                    realized_pnl=Decimal("-101.117900"),
                ),
                pnl_currency="USC",
            )

            c_fix = sqlite3.connect(iso_db)
            c_fix.execute(
                "UPDATE closed_trades SET pnl_currency = NULL WHERE position_id IN ('p_legacy_100x_lot', 'p_dec22_normal_usd')"
            )
            c_fix.commit()
            c_fix.close()

            rows = {r["position_id"]: r for r in load_closed_trades_readonly(iso_db, cutoff_msc=0)}
            self.assertAlmostEqual(rows["p_dec22_normal_usd"]["pnl_usd"], 1.1015, places=3)
            self.assertAlmostEqual(rows["p_post_fix_usc"]["pnl_usd"], -1.0112, places=3)
            self.assertAlmostEqual(rows["p_legacy_100x_lot"]["pnl_usd"], -0.8054, places=3)
            self.assertAlmostEqual(rows["p_legacy_100x_lot"]["pnl_usc"], -80.5411, places=2)

    def test_05_experimental_flow_antitrap_shield_journal_to_agent_bus_counterfactuals_and_trap_test_guard(self) -> None:
        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            paths = agent_bus.BusPaths(ws)
            (ws / "data" / "tuning" / "datasets").mkdir(parents=True, exist_ok=True)
            (ws / "configs").mkdir(parents=True, exist_ok=True)
            seed_src = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
            (ws / "configs" / "flows_seed.json").write_text(json.dumps(seed_src), encoding="utf-8")
            PaperStore(ws / "data" / "paper_trading.sqlite3").initialize(Decimal("40.00"))

            idx_5m = pd.date_range("2026-12-27T08:00:00Z", periods=60, freq="5min", tz="UTC")
            df_5m = pd.DataFrame(
                {
                    "datetime": idx_5m,
                    "open": np.full(len(idx_5m), 3600.0),
                    "high": np.full(len(idx_5m), 3603.5),
                    "low": np.full(len(idx_5m), 3597.5),
                    "close": np.full(len(idx_5m), 3601.5),
                    "volume": 100.0,
                }
            )
            df_5m.loc[len(df_5m) - 1, ["open", "low", "high", "close"]] = [3599.0, 3598.0, 3603.0, 3602.0]
            idx_1h = pd.date_range("2026-12-25T00:00:00Z", periods=55, freq="1h", tz="UTC")
            df_1h = pd.DataFrame(
                {
                    "datetime": idx_1h,
                    "open": np.linspace(3550.0, 3600.0, len(idx_1h)),
                    "high": np.linspace(3554.0, 3604.0, len(idx_1h)),
                    "low": np.linspace(3546.0, 3596.0, len(idx_1h)),
                    "close": np.linspace(3552.0, 3602.0, len(idx_1h)),
                    "volume": 500.0,
                }
            )
            idx_4h = pd.date_range("2026-12-15T00:00:00Z", periods=65, freq="4h", tz="UTC")
            df_4h = pd.DataFrame(
                {
                    "datetime": idx_4h,
                    "open": np.linspace(3480.0, 3600.0, len(idx_4h)),
                    "high": np.linspace(3490.0, 3610.0, len(idx_4h)),
                    "low": np.linspace(3470.0, 3590.0, len(idx_4h)),
                    "close": np.linspace(3485.0, 3605.0, len(idx_4h)),
                    "volume": 1500.0,
                }
            )

            x1_cfg = replace(
                cfgs["X1"],
                db_path=str(ws / "data" / "xau_x1_paper_trading.sqlite3"),
                trigger_tf="5min",
                setup_tf="1h",
                macro_tf="4h",
                london_ny_only=False,
                live_mode=False,
            )
            md_stub = SimpleNamespace(
                connected=True,
                settings=SimpleNamespace(
                    symbol="XAUUSDc",
                    parquet_dir=str(ws / "data" / "ticks"),
                    ohlcv_dir=str(ws / "data" / "ohlcv"),
                ),
            )
            runner = ExperimentalFlowRunner(
                config=x1_cfg,
                market_data=md_stub,
                settings=Settings(paper_db_path=str(ws / "data" / "paper_trading.sqlite3")),
                journal_path=paths.live_journal,
            )

            bar_ts = pd.Timestamp(df_5m.iloc[-1]["datetime"])
            bar_close_ms = int((bar_ts + pd.Timedelta(minutes=5)).timestamp() * 1000) + 1000
            q_now = Quote(
                symbol="XAUUSDc",
                time_msc=bar_close_ms,
                bid=Decimal("3602.00"),
                ask=Decimal("3602.20"),
                cursor="{}",
            )
            poi_zone = SMCZone(
                kind="order_block",
                side="buy",
                lower=3597.5,
                upper=3600.5,
                formed_at=pd.Timestamp("2026-12-27T04:00:00Z"),
                confirmed_at=pd.Timestamp("2026-12-27T05:00:00Z"),
            )
            ep_obj = EnrichedPOI(
                zone=poi_zone,
                width_atr=0.75,
                has_imbalance_or_disp=True,
                has_ob_fvg_overlap=True,
                dr_pos=0.25,
                prior_touches=0,
                deep_mitigated=False,
            )

            with (
                patch("app.experimental_flows.determine_structure_bias", return_value="buy"),
                patch("app.experimental_flows.find_institutional_pois", return_value=[ep_obj]),
                patch("app.experimental_flows.has_mss_displacement", return_value=True),
                patch(
                    "app.experimental_flows.check_smart_antitrap_shield",
                    return_value=("weak_doji_vs_impulse", "Nến xác nhận yếu trước xung lực ngược"),
                ),
            ):
                runner.on_quote(q_now, {"5min": df_5m, "1h": df_1h, "4h": df_4h})

            events = tuning_journal.read_events(paths.live_journal)
            self.assertEqual(len(events), 1)
            ev0 = events[0]
            self.assertEqual(ev0["event"], "blocked")
            self.assertEqual(ev0["gate"], "antitrap_shield")
            self.assertEqual(ev0["flow"], "X1")
            self.assertEqual(ev0["trap_code"], "weak_doji_vs_impulse")
            self.assertGreater(float(ev0["entry"]), 0.0)
            self.assertGreater(float(ev0["stop"]), 0.0)
            self.assertGreater(float(ev0["sl_dist"]), 0.0)

            prod_sim_journal = ws / "prod_default_journal.jsonl"
            with (
                patch.object(tuning_journal, "DEFAULT_JOURNAL_PATH", prod_sim_journal),
                patch.object(tuning_journal, "_PRODUCTION_JOURNAL_PATH", prod_sim_journal),
            ):
                ok_trap = tuning_journal.append_event(
                    "blocked",
                    {"symbol": "XAUUSDc", "flow": "X1", "gate": "antitrap_shield", "trap_code": "TRAP_TEST"},
                    path=prod_sim_journal,
                )
            self.assertFalse(ok_trap)
            self.assertFalse(prod_sim_journal.exists())

            with paths.live_journal.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "logged_at": ev0["logged_at"],
                            "bar_time": ev0["bar_time"],
                            "event": "blocked",
                            "symbol": "XAUUSDc",
                            "flow": "X1",
                            "gate": "antitrap_shield",
                            "trap_code": "TRAP_TEST",
                            "reason": "synthetic_test",
                            "side": "buy",
                            "entry": ev0["entry"],
                            "stop": ev0["stop"],
                        }
                    )
                    + "\n"
                )

            post_idx = pd.date_range(bar_ts, periods=8, freq="5min", tz="UTC")
            hi_post = np.full(len(post_idx), 3604.0)
            lo_post = np.full(len(post_idx), 3599.0)
            lo_post[2] = float(ev0["stop"]) - 3.0
            df_post = pd.concat(
                [
                    df_5m.iloc[:-1],
                    pd.DataFrame(
                        {
                            "datetime": post_idx,
                            "open": 3601.0,
                            "high": hi_post,
                            "low": lo_post,
                            "close": 3600.0,
                            "volume": 100.0,
                        }
                    ),
                ],
                ignore_index=True,
            )
            ohlcv_5m_dir = ws / "data" / "ohlcv" / "5min" / "XAUUSDC"
            ohlcv_5m_dir.mkdir(parents=True, exist_ok=True)
            df_post.to_parquet(ohlcv_5m_dir / "data.parquet", index=False)

            now_eval = datetime.fromisoformat(ev0["logged_at"]) + timedelta(hours=1)
            cf_map = agent_bus._load_gate_counterfactuals(
                paths,
                now_eval,
                roster={"X1": {"symbol": "XAUUSDc", "tfs": "5min/1h/4h", "role": "smc_poi_stack"}},
                current_configs={"X1": {"trigger_tf": "5min", "primary_rr": 1.6}},
            )
            self.assertIn("X1", cf_map)
            sh_stats = [g for g in cf_map["X1"] if g["gate"] == "antitrap_shield"]
            self.assertEqual(len(sh_stats), 1)
            self.assertEqual(sh_stats[0]["n"], 1)
            self.assertEqual(sh_stats[0]["saved_sl"], 1)
            self.assertEqual(sh_stats[0]["clipped_win"], 0)

            _, summary_monthly = msa.generate_audit_report(
                days=30,
                root_dir=ws,
                live_db_path=ws / "data" / "paper_trading.sqlite3",
            )
            xau_shield = summary_monthly.get("antitrap_shield_by_symbol", {}).get("XAUUSDc", {})
            self.assertNotIn("TRAP_TEST", xau_shield.get("by_trap", {}))

    def test_06_update_smc_params_open_position_lock_fail_closed_symbol_and_flow_and_ro_b2_clone(self) -> None:
        seed_src = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            (ws / "configs").mkdir(parents=True, exist_ok=True)
            (ws / "data" / "agent_bus").mkdir(parents=True, exist_ok=True)
            (ws / "data" / "tuning").mkdir(parents=True, exist_ok=True)
            seed_file = ws / "configs" / "flows_seed.json"
            seed_file.write_text(json.dumps(seed_src, indent=2), encoding="utf-8")
            seed_before = seed_file.read_text(encoding="utf-8")

            main_db = ws / "data" / "paper_trading.sqlite3"
            PaperStore(main_db).initialize(Decimal("40.00"))

            b2_db = ws / "data" / "btc_b2_paper_trading.sqlite3"
            b2_store = PaperStore(b2_db)
            b2_store.initialize(Decimal("4690.67"), currency="USC")
            b2_store.open_position(
                PaperPosition(
                    position_id="POS_B2_LIVE_CLONE",
                    symbol="BTCUSDc",
                    side="sell",
                    volume=Decimal("0.13"),
                    entry_price=Decimal("48229.19"),
                    stop_loss=Decimal("49007.02"),
                    take_profit=Decimal("47100.00"),
                    opened_at_msc=_ts_msc("2026-12-28T16:30:07Z"),
                    margin_used=Decimal("1.25"),
                ),
                cursor="{}",
                origin="auto_smc",
            )
            chg_path = ws / "data" / "tuning" / "param_changes.jsonl"
            ledger_path = ws / "data" / "tuning" / "config_ledger.jsonl"

            with self.assertRaises(usp.OpenPositionLockError):
                usp.update_specialized_flow_params(
                    flow_id="B2",
                    symbol="BTCUSDc",
                    buffer_atr_mult=0.65,
                    db_path=main_db,
                    seed_path=seed_file,
                    changes_path=chg_path,
                    api_url="http://127.0.0.1:9",
                    root_dir=ws,
                )
            self.assertEqual(seed_file.read_text(encoding="utf-8"), seed_before)
            self.assertFalse(chg_path.exists())
            self.assertFalse(ledger_path.exists())

            b1_db = ws / "data" / "btc_b1_paper_trading.sqlite3"
            b1_store = PaperStore(b1_db)
            b1_store.initialize(Decimal("40.00"))
            b1_store.open_position(
                PaperPosition(
                    position_id="POS_B1_OPEN",
                    symbol="BTCUSDc",
                    side="buy",
                    volume=Decimal("0.05"),
                    entry_price=Decimal("48500.00"),
                    stop_loss=Decimal("48000.00"),
                    take_profit=Decimal("49500.00"),
                    opened_at_msc=_ts_msc("2026-12-28T18:00:00Z"),
                    margin_used=Decimal("0.48"),
                ),
                cursor="{}",
                origin="auto_b1",
            )
            with self.assertRaises(usp.OpenPositionLockError):
                usp.update_params(
                    symbol="BTCUSDc",
                    displacement_mult=0.75,
                    db_path=main_db,
                    seed_path=seed_file,
                    api_url="http://127.0.0.1:9",
                    log_cooldown=False,
                    root_dir=ws,
                )
            self.assertEqual(seed_file.read_text(encoding="utf-8"), seed_before)

            with (
                patch.object(
                    sys,
                    "argv",
                    [
                        "update_smc_params.py",
                        "--flow",
                        "B2",
                        "--sl-buffer",
                        "0.65",
                        "--db-path",
                        str(main_db),
                        "--seed-path",
                        str(seed_file),
                        "--no-log-cooldown",
                    ],
                ),
                patch.object(usp, "BASE_DIR", ws),
            ):
                rc_b2 = usp.main()
            self.assertEqual(rc_b2, 3)
            self.assertEqual(seed_file.read_text(encoding="utf-8"), seed_before)

    def test_07_regression_update_smc_params_workspace_isolation_no_base_dir_leak(self) -> None:
        seed_src = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as td:
            base_tmp = Path(td)
            fake_prod = base_tmp / "fake_prod_base"
            iso_ws = base_tmp / "isolated_ws"
            for root_cand in (fake_prod, iso_ws):
                (root_cand / "configs").mkdir(parents=True, exist_ok=True)
                (root_cand / "data" / "agent_bus").mkdir(parents=True, exist_ok=True)
                (root_cand / "data" / "tuning").mkdir(parents=True, exist_ok=True)

            prod_seed = dict(seed_src)
            prod_seed["X1"] = {**prod_seed["X1"], "buffer_atr_mult": 0.99}
            (fake_prod / "configs" / "flows_seed.json").write_text(json.dumps(prod_seed), encoding="utf-8")

            iso_seed = dict(seed_src)
            iso_seed["X1"] = {**iso_seed["X1"], "buffer_atr_mult": 0.61}
            iso_seed_file = iso_ws / "configs" / "flows_seed.json"
            iso_seed_file.write_text(json.dumps(iso_seed), encoding="utf-8")

            iso_db = iso_ws / "data" / "paper_trading.sqlite3"
            PaperStore(iso_db).initialize(Decimal("40.00"))

            with (
                patch.object(usp, "BASE_DIR", fake_prod),
                patch("urllib.request.urlopen", side_effect=OSError("offline")),
            ):
                usp.update_params(
                    symbol="XAUUSDc",
                    displacement_mult=0.68,
                    db_path=iso_db,
                    seed_path=iso_seed_file,
                    api_url="http://127.0.0.1:9",
                    log_cooldown=True,
                    root_dir=iso_ws,
                )
                usp.update_specialized_flow_params(
                    flow_id="X6",
                    symbol="XAUUSDc",
                    max_penetration_atr=0.77,
                    db_path=iso_db,
                    seed_path=iso_seed_file,
                    api_url="http://127.0.0.1:9",
                    log_cooldown=True,
                    root_dir=iso_ws,
                )

            fake_prod_changes = fake_prod / "data" / "tuning" / "param_changes.jsonl"
            iso_changes = iso_ws / "data" / "tuning" / "param_changes.jsonl"
            self.assertFalse(
                fake_prod_changes.exists(),
                "update_smc_params leaked param_changes.jsonl writes into BASE_DIR instead of isolated root_dir!",
            )
            self.assertTrue(iso_changes.exists())
            saved_iso_seed = json.loads(iso_seed_file.read_text(encoding="utf-8"))
            self.assertAlmostEqual(float(saved_iso_seed["X1"]["buffer_atr_mult"]), 0.61, places=3)

    def test_08_price_stream_tensor_vs_symbol_price_stream_slice_after_multi_gap_exact_1to1(self) -> None:
        day_ms = 86_400_000
        tick_msc = np.array(
            [
                100_000,
                130_000,
                210_000,
                520_000,
                530_000,
                800_000,
                day_ms + 200_000,
            ],
            dtype=np.int64,
        )
        tick_bid = np.array([2650.0, 2650.3, 2650.8, 2652.0, 2652.4, 2655.0, 2660.0], dtype=np.float64)
        tick_ask = tick_bid + 0.20

        sub_msc = np.array(
            [
                50_000,
                160_000,
                270_000,
                350_000,
                460_000,
                580_000,
                630_000,
                690_000,
                740_000,
                day_ms + 50_000,
            ],
            dtype=np.int64,
        )
        sub_bid = np.array(
            [2648.0, 2649.0, 2641.0, 2638.5, 2645.0, 2652.8, 2653.0, 2653.5, 2654.0, 2658.0],
            dtype=np.float64,
        )
        sub_ask = sub_bid + 0.25

        tensor = PriceStreamTensor(
            symbol="XAUUSDc",
            spread_cost=0.20,
            slippage_cost=0.05,
            tick_msc=tick_msc,
            tick_bid=tick_bid,
            tick_ask=tick_ask,
            sub_msc=sub_msc,
            sub_bid=sub_bid,
            sub_ask=sub_ask,
        )
        stream_from_tensor = SymbolPriceStream.from_tensor(tensor)

        with tempfile.TemporaryDirectory() as td:
            b_dir = Path(td) / "mmap_bundle"
            MmapBundle.export(b_dir, {}, {"XAUUSDC": tensor})
            attached = MmapBundle.attach(b_dir)
            try:
                mmap_tensor = attached.get_stream_tensor("XAUUSDc")
                self.assertIsNotNone(mmap_tensor)
                assert mmap_tensor is not None
                stream_from_mmap = SymbolPriceStream.from_tensor(mmap_tensor)
                for entry_probe, max_d in ((20_000, 1), (95_000, 1), (210_000, 2), (525_000, 1), (900_000, 1)):
                    t_a, b_a, a_a, ex_a = tensor.slice_after(entry_probe, max_days=max_d)
                    t_c, b_c, a_c, ex_c = stream_from_tensor.slice_after(entry_probe, max_days=max_d)
                    t_m, b_m, a_m, ex_m = mmap_tensor.slice_after(entry_probe, max_days=max_d)
                    t_sm, b_sm, a_sm, ex_sm = stream_from_mmap.slice_after(entry_probe, max_days=max_d)

                    for t_other, b_other, a_other, ex_other in (
                        (t_c, b_c, a_c, ex_c),
                        (t_m, b_m, a_m, ex_m),
                        (t_sm, b_sm, a_sm, ex_sm),
                    ):
                        np.testing.assert_array_equal(t_a, t_other)
                        np.testing.assert_array_almost_equal(b_a, b_other, decimal=9)
                        np.testing.assert_array_almost_equal(a_a, a_other, decimal=9)
                        self.assertEqual(ex_a, ex_other)

                t_mid, _, _, _ = tensor.slice_after(95_000, max_days=1)
                self.assertNotIn(160_000, t_mid.tolist())
                self.assertIn(270_000, t_mid.tolist())
                self.assertIn(350_000, t_mid.tolist())
                self.assertIn(630_000, t_mid.tolist())
            finally:
                attached.close()

    def test_09_classify_close_outcome_buy_sell_symmetry_partial_runner_and_be_slippage(self) -> None:
        sym_cases = [
            ("XAUUSDc", Decimal("2650.00"), Decimal("0.20"), Decimal("0.12"), Decimal("8.00")),
            ("BTCUSDc", Decimal("90000.00"), Decimal("20.00"), Decimal("8.00"), Decimal("500.00")),
            ("EURUSDc", Decimal("1.08500"), Decimal("0.00010"), Decimal("0.00006"), Decimal("0.00200")),
            ("USDJPYc", Decimal("155.000"), Decimal("0.015"), Decimal("0.008"), Decimal("0.300")),
            ("USOILc", Decimal("78.500"), Decimal("0.020"), Decimal("0.012"), Decimal("0.500")),
        ]
        for sym, entry, be_off, slip, full_sl_dist in sym_cases:
            buy_partial = classify_close_outcome(
                "stop_loss",
                Decimal("0.65"),
                side="buy",
                entry_price=entry,
                stop_loss=entry + be_off,
                exit_price=entry - slip,
                symbol=sym,
                partial_tp_done=True,
            )
            sell_partial = classify_close_outcome(
                "stop_loss",
                Decimal("0.65"),
                side="sell",
                entry_price=entry,
                stop_loss=entry - be_off,
                exit_price=entry + slip,
                symbol=sym,
                partial_tp_done=True,
            )
            self.assertEqual(buy_partial, "trailing_profit", msg=f"{sym} BUY partial runner")
            self.assertEqual(sell_partial, "trailing_profit", msg=f"{sym} SELL partial runner")

            buy_note_partial = classify_close_outcome(
                "stop_loss",
                Decimal("0.42"),
                side="buy",
                entry_price=entry,
                stop_loss=entry + be_off,
                exit_price=entry - slip,
                symbol=sym,
                partial_tp_done=False,
                close_note="partial_tp_runner_sl",
            )
            sell_note_partial = classify_close_outcome(
                "stop_loss",
                Decimal("0.42"),
                side="sell",
                entry_price=entry,
                stop_loss=entry - be_off,
                exit_price=entry + slip,
                symbol=sym,
                partial_tp_done=False,
                close_note="partial_tp_runner_sl",
            )
            self.assertEqual(buy_note_partial, "trailing_profit")
            self.assertEqual(sell_note_partial, "trailing_profit")

            buy_be_slip = classify_close_outcome(
                "stop_loss",
                Decimal("-0.18"),
                side="buy",
                entry_price=entry,
                stop_loss=entry + be_off,
                exit_price=entry - slip,
                symbol=sym,
                partial_tp_done=False,
            )
            sell_be_slip = classify_close_outcome(
                "stop_loss",
                Decimal("-0.18"),
                side="sell",
                entry_price=entry,
                stop_loss=entry - be_off,
                exit_price=entry + slip,
                symbol=sym,
                partial_tp_done=False,
            )
            self.assertEqual(buy_be_slip, "break_even", msg=f"{sym} BUY BE slip")
            self.assertEqual(sell_be_slip, "break_even", msg=f"{sym} SELL BE slip")

            buy_real_sl = classify_close_outcome(
                "stop_loss",
                Decimal("-1.05"),
                side="buy",
                entry_price=entry,
                stop_loss=entry - full_sl_dist,
                exit_price=entry - full_sl_dist - slip,
                symbol=sym,
            )
            sell_real_sl = classify_close_outcome(
                "stop_loss",
                Decimal("-1.05"),
                side="sell",
                entry_price=entry,
                stop_loss=entry + full_sl_dist,
                exit_price=entry + full_sl_dist + slip,
                symbol=sym,
            )
            self.assertEqual(buy_real_sl, "stop_loss")
            self.assertEqual(sell_real_sl, "stop_loss")

        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td)
            x5_db = data_dir / "xau_x5_paper_trading.sqlite3"
            st = PaperStore(x5_db)
            st.initialize(Decimal("40.00"))
            ref_utc = pd.Timestamp("2026-12-20T14:00:00Z")
            t_close_ms = int((ref_utc - pd.Timedelta(hours=1)).timestamp() * 1000)

            for side_s, sl_px, ex_px in (
                ("buy", Decimal("2650.15"), Decimal("2649.85")),
                ("sell", Decimal("2649.85"), Decimal("2650.15")),
            ):
                pid = f"be_slip_{side_s}"
                p_be = PaperPosition(
                    position_id=pid,
                    symbol="XAUUSDc",
                    side=side_s,
                    volume=Decimal("0.02"),
                    entry_price=Decimal("2650.00"),
                    stop_loss=sl_px,
                    take_profit=Decimal("2670.00") if side_s == "buy" else Decimal("2630.00"),
                    opened_at_msc=t_close_ms - 60_000,
                    margin_used=Decimal("1.06"),
                )
                st.open_position(p_be, cursor="{}", origin="auto_x5")
                st.close_position(
                    pid,
                    PaperTrade(
                        position=p_be,
                        exit_price=ex_px,
                        closed_at_msc=t_close_ms,
                        reason="stop_loss",
                        realized_pnl=Decimal("-0.30"),
                    ),
                    pnl_currency="USD",
                )

            sl_map, _ = _resolve_db_carry_sl_cooldowns("XAUUSDc", "X5", ref_utc, data_dir=data_dir)
            self.assertNotIn("buy", sl_map)
            self.assertNotIn("sell", sl_map)

    def test_10_regression_parity_drift_audit_partial_tp_runner_be_slippage_matches_bt_trail(self) -> None:
        seed_src = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            data_dir = ws / "data"
            cfg_dir = ws / "configs"
            data_dir.mkdir(parents=True, exist_ok=True)
            cfg_dir.mkdir(parents=True, exist_ok=True)
            (cfg_dir / "flows_seed.json").write_text(json.dumps(seed_src), encoding="utf-8")

            main_db = data_dir / "paper_trading.sqlite3"
            st = PaperStore(main_db)
            st.initialize(Decimal("40.00"), currency="USD")

            t_open_buy = _ts_msc("2026-12-26T10:00:02Z")
            t_close_buy = _ts_msc("2026-12-26T11:30:00Z")
            p_buy = PaperPosition(
                position_id="POS_PARTIAL_BUY",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.02"),
                entry_price=Decimal("3600.00"),
                stop_loss=Decimal("3600.15"),
                take_profit=Decimal("3616.00"),
                opened_at_msc=t_open_buy,
                margin_used=Decimal("1.44"),
            )
            st.open_position(p_buy, cursor="{}", origin="auto_x1")
            st.save_position_lifecycle(
                "POS_PARTIAL_BUY",
                partial_tp_done=True,
                initial_risk=Decimal("10.00"),
            )
            st.close_position(
                "POS_PARTIAL_BUY",
                PaperTrade(
                    position=p_buy,
                    exit_price=Decimal("3599.90"),
                    closed_at_msc=t_close_buy,
                    reason="stop_loss",
                    realized_pnl=Decimal("0.25"),
                ),
                pnl_currency="USD",
                close_note="partial_tp_runner_sl",
            )

            t_open_sell = _ts_msc("2026-12-26T14:00:02Z")
            t_close_sell = _ts_msc("2026-12-26T15:30:00Z")
            p_sell = PaperPosition(
                position_id="POS_PARTIAL_SELL",
                symbol="XAUUSDc",
                side="sell",
                volume=Decimal("0.02"),
                entry_price=Decimal("3600.00"),
                stop_loss=Decimal("3599.85"),
                take_profit=Decimal("3584.00"),
                opened_at_msc=t_open_sell,
                margin_used=Decimal("1.44"),
            )
            st.open_position(p_sell, cursor="{}", origin="auto_x1")
            st.save_position_lifecycle(
                "POS_PARTIAL_SELL",
                partial_tp_done=True,
                initial_risk=Decimal("10.00"),
            )
            st.close_position(
                "POS_PARTIAL_SELL",
                PaperTrade(
                    position=p_sell,
                    exit_price=Decimal("3600.10"),
                    closed_at_msc=t_close_sell,
                    reason="stop_loss",
                    realized_pnl=Decimal("0.25"),
                ),
                pnl_currency="USD",
                close_note="partial_tp_runner_sl",
            )

            rt_trades = {t["position_id"]: t for t in load_closed_trades_readonly(main_db, cutoff_msc=0)}
            self.assertEqual(rt_trades["POS_PARTIAL_BUY"]["outcome"], "trailing_profit")
            self.assertEqual(rt_trades["POS_PARTIAL_SELL"]["outcome"], "trailing_profit")

            loaded_db = pda.load_closed_and_open_db_trades(
                root_dir=ws,
                data_dir=data_dir,
                start_utc="2026-12-26T00:00:00Z",
                end_utc="2026-12-27T00:00:00Z",
                flows={"X1"},
            )
            by_pid = {t["position_id"]: t for t in loaded_db["window_trades"]}
            self.assertEqual(by_pid["POS_PARTIAL_BUY"]["outcome"], "TRAIL")
            self.assertEqual(by_pid["POS_PARTIAL_SELL"]["outcome"], "TRAIL")

    def test_11_tuning_build_and_report_e2e_smc_poi_stack_and_tiered_dol_skip(self) -> None:
        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        df_t, df_s, df_m = _build_synthetic_ohlcv(trig_freq="15min", setup_freq="1h", macro_freq="4h")
        allow_ctx = ContextGateDecision(allowed=True, reason="ok", origin_ok=True, phase_ok=True, accum_ok=True)

        formed_ts = pd.Timestamp("2026-11-18T00:00:00Z")
        z_ob = SMCZone(
            kind="order_block",
            side="buy",
            lower=float(df_t["low"].min()) - 5.0,
            upper=float(df_t["high"].max()) + 5.0,
            formed_at=formed_ts,
            confirmed_at=formed_ts + pd.Timedelta(hours=1),
        )
        ep_wide = EnrichedPOI(
            zone=z_ob,
            width_atr=0.9,
            has_imbalance_or_disp=True,
            has_ob_fvg_overlap=True,
            dr_pos=0.25,
            prior_touches=0,
            deep_mitigated=False,
        )

        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            ds_dir = td_p / "datasets"
            ds_dir.mkdir(parents=True, exist_ok=True)
            tune_store = ParquetOHLCVStore(str(td_p / "tune_ohlcv"))
            live_store = ParquetOHLCVStore(str(td_p / "live_ohlcv"))
            for tf_name, frame in (("15min", df_t), ("1h", df_s), ("4h", df_m)):
                tune_store.save_frame(tf_name, "XAUUSDC", frame)

            x1_cfg = replace(
                cfgs["X1"],
                trigger_tf="15min",
                setup_tf="1h",
                macro_tf="4h",
                london_ny_only=False,
                tp_mode="legacy_rr",
                min_opposing_htf_ob_room_r=None,
                max_macro_e21_counter_atr=None,
                max_setup_e21_stretch_atr=None,
                trigger_invalidation=False,
                max_chase_atr=20.0,
                max_mss_body_atr=10.0,
            )
            x2_dol_cfg = replace(
                cfgs["X2"],
                trigger_tf="15min",
                setup_tf="1h",
                macro_tf="4h",
                htf_bias_tf=None,
                london_ny_only=False,
                tp_mode="tiered_clear_path_dol",
                primary_rr=1.80,
                min_opposing_htf_ob_room_r=None,
            )

            def _selective_dol(*, side: str, entry: float, risk: float, primary_rr: float, **_kw):
                if float(primary_rr) >= 1.75:
                    return TieredDOLResult(
                        target=None,
                        effective_rr=0.0,
                        dol_tag="none",
                        rejected_gate="wall_4h_ob",
                    )
                tgt = (float(entry) + float(risk) * float(primary_rr)) if side == "buy" else (float(entry) - float(risk) * float(primary_rr))
                return TieredDOLResult(
                    target=Decimal(str(round(tgt, 2))),
                    effective_rr=float(primary_rr),
                    dol_tag="tier_rr",
                    rejected_gate=None,
                )

            with (
                patch.object(tbd, "DATASET_DIR", ds_dir),
                patch.object(tbd, "OHLCV_DIR", td_p / "tuning_ohlcv"),
                patch.object(tbd, "flow_meta_path", side_effect=lambda fid: ds_dir / f"FLOW_{fid}_meta.json"),
                patch.object(tbd, "flow_dataset_path", side_effect=lambda fid: ds_dir / f"FLOW_{fid}_signals.parquet"),
                patch.object(tr, "flow_meta_path", side_effect=lambda fid: ds_dir / f"FLOW_{fid}_meta.json"),
                patch.object(tr, "flow_dataset_path", side_effect=lambda fid: ds_dir / f"FLOW_{fid}_signals.parquet"),
                patch.object(tbd, "evaluate_flow_context_gate", return_value=allow_ctx),
                patch.object(tbd, "determine_structure_bias", return_value="buy"),
                patch.object(tbd, "find_institutional_pois", return_value=[ep_wide]),
                patch.object(tbd, "has_mss_displacement", return_value=True),
                patch.object(tbd, "check_smart_antitrap_shield", return_value=(None, None)),
                patch.object(tbd.liquidity_context, "select_tiered_clear_path_dol_target", side_effect=_selective_dol),
            ):
                tbd.build_specialized_flow(x1_cfg, [2], [0.12], 14, True, tune_store, live_store)
                tbd.build_specialized_flow(x2_dol_cfg, [2], [0.12], 14, True, tune_store, live_store)

                md_x1, summ_x1 = tr.analyze_specialized_flow(x1_cfg, 14, {})
                md_x2, summ_x2 = tr.analyze_specialized_flow(x2_dol_cfg, 14, {})

            self.assertEqual(summ_x1["status"], "ok")
            self.assertEqual(summ_x1["builder_version"], 33)
            self.assertGreater(summ_x1["baseline"]["n"], 0)
            self.assertIn("X1", md_x1)

            self.assertEqual(summ_x2["status"], "ok")
            self.assertEqual(summ_x2["builder_version"], 33)
            self.assertEqual(summ_x2["baseline"]["n"], 0)
            self.assertIn("X2", md_x2)

            df_x2 = pd.read_parquet(ds_dir / "FLOW_X2_signals.parquet")
            self.assertGreater(len(df_x2), 0)
            self.assertTrue((df_x2["out_flow"] == "SKIP").all())
            self.assertTrue((df_x2["out_15"] != "SKIP").any())
            bus_filtered = agent_bus._filter_flow_dataset_signals_bus(
                df_x2,
                {"swing_left": 2, "displacement_mult": float(x2_dol_cfg.displacement_mult)},
                "XAUUSDC",
                "liq_breakout",
                pd,
            )
            self.assertTrue(bus_filtered.empty)

    def test_12_tuning_build_and_report_e2e_silver_bullet_and_ote_confluence(self) -> None:
        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        df_t, df_s, df_m = _build_synthetic_ohlcv(
            start_iso="2026-11-16T00:00:00Z",
            periods=1800,
            trig_freq="15min",
            setup_freq="1h",
            macro_freq="4h",
        )
        allow_ctx = ContextGateDecision(allowed=True, reason="ok", origin_ok=True, phase_ok=True, accum_ok=True)
        z_sb = SMCZone(
            kind="silver_bullet",
            side="buy",
            lower=float(df_t["low"].min()) - 2.0,
            upper=float(df_t["high"].max()) + 2.0,
            formed_at=pd.Timestamp("2026-11-20T15:00:00Z"),
            confirmed_at=pd.Timestamp("2026-11-20T15:15:00Z"),
        )
        z_ote = SMCZone(
            kind="ote_confluence",
            side="buy",
            lower=float(df_t["low"].min()) - 2.0,
            upper=float(df_t["high"].max()) + 2.0,
            formed_at=pd.Timestamp("2026-11-20T12:00:00Z"),
            confirmed_at=pd.Timestamp("2026-11-20T13:00:00Z"),
        )

        def _fake_sb_zones(trig_sub, setup_sub, bias, *, bar_close_utc, **_kw):
            ts_u = pd.Timestamp(bar_close_utc)
            if ts_u.hour == 15:
                return ([z_sb], "ny_am_sb", int(ts_u.strftime("%Y%m%d")))
            return ([], None, 0)

        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            ds_dir = td_p / "datasets"
            ds_dir.mkdir(parents=True, exist_ok=True)
            tune_store = ParquetOHLCVStore(str(td_p / "tune_ohlcv"))
            live_store = ParquetOHLCVStore(str(td_p / "live_ohlcv"))
            for sym_k in ("XAUUSDC", "BTCUSDC"):
                for tf_name, frame in (("15min", df_t), ("1h", df_s), ("4h", df_m)):
                    tune_store.save_frame(tf_name, sym_k, frame)

            x11_cfg = replace(
                cfgs["X11"],
                trigger_tf="15min",
                setup_tf="1h",
                macro_tf="4h",
                tp_mode="legacy_rr",
                london_ny_only=False,
                align_setup_bias=False,
                min_opposing_htf_ob_room_r=None,
                max_chase_atr=25.0,
                max_mss_body_atr=10.0,
            )
            b12_cfg = replace(
                cfgs["B12"],
                trigger_tf="15min",
                setup_tf="1h",
                macro_tf="4h",
                tp_mode="legacy_rr",
                london_ny_only=False,
                align_setup_bias=False,
                min_opposing_htf_ob_room_r=None,
                zone_ttl_bars=5000,
                max_chase_atr=25.0,
                max_mss_body_atr=10.0,
            )

            with (
                patch.object(tbd, "DATASET_DIR", ds_dir),
                patch.object(tbd, "OHLCV_DIR", td_p / "tuning_ohlcv"),
                patch.object(tbd, "flow_meta_path", side_effect=lambda fid: ds_dir / f"FLOW_{fid}_meta.json"),
                patch.object(tbd, "flow_dataset_path", side_effect=lambda fid: ds_dir / f"FLOW_{fid}_signals.parquet"),
                patch.object(tr, "flow_meta_path", side_effect=lambda fid: ds_dir / f"FLOW_{fid}_meta.json"),
                patch.object(tr, "flow_dataset_path", side_effect=lambda fid: ds_dir / f"FLOW_{fid}_signals.parquet"),
                patch.object(tbd, "evaluate_flow_context_gate", return_value=allow_ctx),
                patch.object(tbd, "determine_structure_bias", return_value="buy"),
                patch.object(tbd, "find_silver_bullet_zones", side_effect=_fake_sb_zones),
                patch.object(tbd, "detect_poi_zones_by_kind", return_value=[z_ote]),
                patch.object(tbd, "has_mss_displacement", return_value=True),
            ):
                tbd.build_specialized_flow(x11_cfg, [2], [0.12], 14, True, tune_store, live_store)
                tbd.build_specialized_flow(b12_cfg, [2], [0.12], 14, True, tune_store, live_store)

                _, summ_x11 = tr.analyze_specialized_flow(x11_cfg, 14, {})
                _, summ_b12 = tr.analyze_specialized_flow(b12_cfg, 14, {})

            self.assertEqual(summ_x11["status"], "ok")
            self.assertEqual(summ_x11["builder_version"], 33)
            self.assertGreater(summ_x11["baseline"]["n"], 0)
            self.assertIn("displacement_mult", summ_x11["decisions"])

            self.assertEqual(summ_b12["status"], "ok")
            self.assertEqual(summ_b12["builder_version"], 33)
            self.assertGreaterEqual(summ_b12["baseline"]["n"], 1)
            self.assertIn("displacement_mult", summ_b12["decisions"])

    def test_13_paper_flow_daily_stop_3r_and_shared_registry_across_usc_and_usd(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            x2_db = ws / "x2_paper.sqlite3"
            seed_file = ws / "flows_seed.json"
            seed_file.write_text(
                json.dumps(
                    {
                        "X2": {
                            "flow_id": "X2",
                            "name": "Gold Breakout",
                            "symbol": "XAUUSDc",
                            "poi_kind": "liq_breakout",
                            "trigger_tf": "5min",
                            "setup_tf": "15min",
                            "macro_tf": "1h",
                            "db_path": str(x2_db),
                            "initial_balance": 40.0,
                            "enabled": True,
                            "live_mode": False,
                        }
                    }
                ),
                encoding="utf-8",
            )

            pre_store = PaperStore(x2_db)
            pre_store.initialize(Decimal("4000.00"), currency="USC")
            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
            day_start_ms = (now_ms // 86_400_000) * 86_400_000
            q_now = Quote(
                symbol="XAUUSDc",
                time_msc=day_start_ms + 36_000_000,
                bid=Decimal("3600.00"),
                ask=Decimal("3600.20"),
                cursor="{}",
            )
            spec_xau = _make_spec("XAUUSDc")
            md = SimpleNamespace(
                connected=True,
                settings=SimpleNamespace(
                    symbol="XAUUSDc",
                    parquet_dir=str(ws / "ticks"),
                    ohlcv_dir=str(ws / "ohlcv"),
                ),
                get_symbols=lambda: [spec_xau],
                list_symbols_sync=lambda: [spec_xau],
                get_symbol_spec_sync=lambda sym: spec_xau,
                get_latest_quote=lambda sym: q_now,
                get_quote_age_seconds=lambda sym: 0.1,
            )
            pre_svc = PaperTradingService(
                store=pre_store,
                market_data=md,
                isolated_paper_label="X2",
            )
            pre_svc._specs = {"xauusdc": spec_xau}
            pre_svc.recovery_complete = True
            shared_reg: dict[str, tuple[PaperStore, PaperTradingService]] = {
                str(x2_db.resolve()): (pre_store, pre_svc)
            }

            mgr = create_isolated_experimental_flow_manager(
                ws,
                ExperimentalFlowManager,
                market_data=md,
                settings=Settings(paper_db_path=str(ws / "paper_trading.sqlite3")),
                config_path=seed_file,
                shared_paper_registry=shared_reg,
                journal_path=ws / "j.jsonl",
            )
            runner = mgr.runners["X2"]
            self.assertIs(runner.service, pre_svc)

            for idx_loss in range(2):
                pid = f"p_usc_loss_{idx_loss}"
                p_l = PaperPosition(
                    position_id=pid,
                    symbol="XAUUSDc",
                    side="buy",
                    volume=Decimal("0.08"),
                    entry_price=Decimal("3600.00"),
                    stop_loss=Decimal("3590.00"),
                    take_profit=Decimal("3620.00"),
                    opened_at_msc=day_start_ms + 3_600_000 * (idx_loss + 1),
                    margin_used=Decimal("57.60"),
                )
                pre_store.open_position(p_l, cursor="{}", origin="auto_x2")
                pre_store.close_position(
                    pid,
                    PaperTrade(
                        position=p_l,
                        exit_price=Decimal("3590.00"),
                        closed_at_msc=day_start_ms + 3_600_000 * (idx_loss + 1) + 60_000,
                        reason="stop_loss",
                        realized_pnl=Decimal("-80.00"),
                    ),
                    pnl_currency="USC",
                )

            runner._enforce_paper_flow_daily_stop(
                ref_msc=int(q_now.time_msc),
                quote=q_now,
                origin_tag="auto_x2",
            )

            p_l3 = PaperPosition(
                position_id="p_usc_loss_3",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("3600.00"),
                stop_loss=Decimal("3590.00"),
                take_profit=Decimal("3620.00"),
                opened_at_msc=day_start_ms + 18_000_000,
                margin_used=Decimal("72.00"),
            )
            pre_store.open_position(p_l3, cursor="{}", origin="auto_x2")
            pre_store.close_position(
                "p_usc_loss_3",
                PaperTrade(
                    position=p_l3,
                    exit_price=Decimal("3590.00"),
                    closed_at_msc=day_start_ms + 18_060_000,
                    reason="stop_loss",
                    realized_pnl=Decimal("-100.00"),
                ),
                pnl_currency="USC",
            )

            with self.assertRaises(PaperTradingError):
                runner._enforce_paper_flow_daily_stop(
                    ref_msc=int(q_now.time_msc),
                    quote=q_now,
                    origin_tag="auto_x2",
                )

    def test_14_regression_mmap_bundle_export_canonical_symbol_case_lookup(self) -> None:
        tensor = PriceStreamTensor(
            symbol="XAUUSDc",
            spread_cost=0.20,
            slippage_cost=0.05,
            tick_msc=np.array([100_000, 500_000], dtype=np.int64),
            tick_bid=np.array([2650.0, 2651.0], dtype=np.float64),
            tick_ask=np.array([2650.2, 2651.2], dtype=np.float64),
            sub_msc=np.array([250_000], dtype=np.int64),
            sub_bid=np.array([2645.0], dtype=np.float64),
            sub_ask=np.array([2645.2], dtype=np.float64),
        )
        with tempfile.TemporaryDirectory() as td:
            b_dir = Path(td) / "mmap_canonical"
            MmapBundle.export(b_dir, {}, {"XAUUSDc": tensor})
            attached = MmapBundle.attach(b_dir)
            try:
                loaded = attached.get_stream_tensor("XAUUSDc")
                self.assertIsNotNone(
                    loaded,
                    "MmapBundle.export silently dropped canonical symbol key 'XAUUSDc' after uppercasing!",
                )
            finally:
                attached.close()


if __name__ == "__main__":
    unittest.main()
