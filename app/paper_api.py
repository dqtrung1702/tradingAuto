from __future__ import annotations

import heapq
import json
import logging
import math
import os
from pathlib import Path
import sqlite3
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException, Request
import pandas as pd
from pydantic import BaseModel, ConfigDict, field_validator

from . import liquidity_context
from .config import Settings, get_settings
from .configs import (
    CENT_ACCOUNT_CURRENCIES,
    DAILY_LOSS_FRACTION as _CFG_DAILY_LOSS_FRACTION,
    LIVE_SYMBOLS,
    MAX_QUOTE_AGE_SECONDS,
    TRADE_RISK_FRACTION,
    get_risk_profile,
    get_symbol_profile,
)
from .market_data import HistoryUnavailableError, MarketDataError, MT5MarketDataService
from .paper_store import PaperAutoState as PaperAutoState, PaperStore
from .paper_trading import (
    PAPER_LEVERAGE as PAPER_LEVERAGE,
    SUPPORTED_TRADE_CALC_MODES,
    PaperAccountSummary,
    PaperPosition,
    PaperTrade,
    PaperTradingError,
    Quote,
    Side,
    SymbolSpec,
    entry_price,
    protective_exit,
    required_margin,
    unrealized_pnl,
    validate_open_order,
)
from .parquet_store import ParquetTickStore
from .smc_risk import (
    MAX_TP_EXTENSIONS,
    NEAR_TP_TRIGGER_FRACTION,
    check_break_even_trigger,
    check_momentum_tp_extension,
    daily_loss_reached,
    get_current_session_checkpoint,
    size_volume_for_risk,
)

logger = logging.getLogger(__name__)
USD_CURRENCY = "USD"
USD_EQUIVALENT_CURRENCIES = {"USD", "USC", "CENT", "CENTS", "EUC"}
DAILY_LOSS_FRACTION = _CFG_DAILY_LOSS_FRACTION
HCM = ZoneInfo("Asia/Ho_Chi_Minh")
_ORIG_PAPER_PRE_NEWS_SHIELD = liquidity_context.check_pre_news_shield


def _read_symbol_auto_tf_readonly(db_path: Path, symbol: str, slot: int) -> str:
    if not db_path.exists():
        return ""
    uri = f"file:{db_path.resolve().as_posix()}?mode=ro"
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=2.0)
        conn.row_factory = sqlite3.Row
        has_tbl = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='paper_symbol_auto_state'"
        ).fetchone()
        if has_tbl is None:
            return ""
        row = conn.execute(
            "SELECT * FROM paper_symbol_auto_state WHERE LOWER(symbol) = LOWER(?) LIMIT 1",
            (symbol.strip(),),
        ).fetchone()
        if row is None:
            return ""
        rk = set(row.keys())
        if slot == 2:
            v2 = row["l2_trigger_tf"] if "l2_trigger_tf" in rk else None
            v1 = row["trigger_tf"] if "trigger_tf" in rk else None
            return str(v2 or v1 or "").strip()
        v1 = row["trigger_tf"] if "trigger_tf" in rk else None
        return str(v1 or "").strip()
    except Exception:
        return ""
    finally:
        if conn is not None:
            conn.close()


@dataclass(frozen=True)
class OrderPreview:
    symbol: str
    side: Side
    volume: Decimal
    entry_price: Decimal
    margin_required: Decimal
    margin_available: Decimal
    stop_loss: Decimal | None = None
    take_profit: Decimal | None = None


class TradingUnavailableError(RuntimeError):
    pass


class PositionNotFoundError(PaperTradingError):
    pass


class PositionAlreadyClosedError(PaperTradingError):
    pass


class OpenPositionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    side: Literal["buy", "sell"]
    volume: Decimal
    stop_loss: Decimal | None = None
    take_profit: Decimal | None = None

    @field_validator("stop_loss", "take_profit", mode="before")
    @classmethod
    def _empty_to_none(cls, value: Any) -> Any:
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        return value


class WatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str


class AutoControlRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    action: Literal["enable", "pause", "resume", "disable"]
    symbol: str | None = None


class AutoStrategyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    strategy_mode: Literal["smc"] = "smc"
    symbol: str | None = None


class AutoTimeframeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str | None = None
    timeframe_preset: str | None = None
    trigger_tf: str | None = None
    setup_tf: str | None = None
    macro_tf: str | None = None
    displacement_mult: float | None = None
    buffer_atr_mult: float | None = None
    swing_left: int | None = None
    max_penetration_atr: float | None = None
    min_wick_body_ratio: float | None = None
    eqh_tolerance_atr: float | None = None
    primary_rr: float | None = None
    clear_primary_rr: bool = False
    max_chase_atr: float | None = None
    clear_max_chase_atr: bool = False
    max_mss_body_atr: float | None = None
    clear_max_mss_body_atr: bool = False
    l1_sl_min_dist: float | None = None
    clear_l1_sl_min_dist: bool = False
    l1_sl_max_dist: float | None = None
    clear_l1_sl_max_dist: bool = False
    l1_tp_floor: float | None = None
    clear_l1_tp_floor: bool = False
    l1_tp_ceiling: float | None = None
    clear_l1_tp_ceiling: bool = False
    l1_max_sl_atr: float | None = None
    clear_l1_max_sl_atr: bool = False
    l1_max_sl_chase_atr: float | None = None
    clear_l1_max_sl_chase_atr: bool = False
    l1_ob_only: bool | None = None
    clear_l1_ob_only: bool = False
    l1_align_setup: bool | None = None
    clear_l1_align_setup: bool = False
    l1_london_ny_only: bool | None = None
    clear_l1_london_ny_only: bool = False


class AutoL1ConfigRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str | None = None
    enabled: bool | None = None
    paused: bool | None = None
    l1_live_mode: bool | None = None
    execution_mode: str | None = None


class AutoL2ConfigRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str | None = None
    l2_enabled: bool | None = None
    l2_timeframe_preset: str | None = None
    l2_trigger_tf: str | None = None
    l2_setup_tf: str | None = None
    l2_macro_tf: str | None = None
    l2_buffer_atr_mult: float | None = None
    l2_swing_left: int | None = None
    max_penetration_atr: float | None = None
    min_wick_body_ratio: float | None = None
    eqh_tolerance_atr: float | None = None
    l2_min_penetration_atr: float | None = None
    l2_primary_rr: float | None = None
    l2_min_opposing_rr: float | None = None
    l2_max_opposing_rr: float | None = None
    l2_min_pool_score: float | None = None
    clear_l2_min_pool_score: bool = False
    l2_allow_counter_setup: bool | None = None
    clear_l2_allow_counter_setup: bool = False
    l2_sl_min_dist: float | None = None
    clear_l2_sl_min_dist: bool = False
    l2_sl_max_dist: float | None = None
    clear_l2_sl_max_dist: bool = False
    l2_tp_floor: float | None = None
    clear_l2_tp_floor: bool = False
    l2_tp_ceiling: float | None = None
    clear_l2_tp_ceiling: bool = False
    l2_max_sl_atr: float | None = None
    clear_l2_max_sl_atr: bool = False
    l2_max_sl_chase_atr: float | None = None
    clear_l2_max_sl_chase_atr: bool = False
    l2_exclude_htf_swing: bool | None = None
    clear_l2_exclude_htf_swing: bool = False
    l2_live_mode: bool | None = None
    execution_mode: str | None = None


class BypassDailyLossRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    bypass: bool = True
    reset_capital: bool = True
    symbol: str | None = None


class PaperTradingService:
    def __init__(
        self,
        store: PaperStore,
        market_data: MT5MarketDataService,
        *,
        isolated_paper_label: str | None = None,
        effective_config_snapshot: Any | None = None,
        account_currency: str | None = None,
    ) -> None:
        self.store = store
        self.market_data = market_data
        self.isolated_paper_label = isolated_paper_label
        resolved_ccy = str(account_currency or "").strip().upper()
        if not resolved_ccy:
            try:
                if hasattr(store, "get_account"):
                    acc_obj = store.get_account()
                    cand_ccy = getattr(acc_obj, "currency", None)
                    if isinstance(cand_ccy, str) and cand_ccy.strip():
                        resolved_ccy = cand_ccy.strip().upper()
            except Exception:
                resolved_ccy = ""
        self.account_currency = resolved_ccy or "USD"
        if effective_config_snapshot is None:
            from .effective_config import resolve_effective_config_snapshot

            config_db_path = store.db_path
            if isolated_paper_label:
                central_db = Path(store.db_path).parent / "paper_trading.sqlite3"
                if central_db.exists():
                    config_db_path = central_db
            effective_config_snapshot = resolve_effective_config_snapshot(db_path=config_db_path)
        self.effective_config_snapshot = effective_config_snapshot
        self._configured_symbol = (
            (market_data.settings.symbol or "").strip()
            if hasattr(market_data, "settings") and market_data.settings is not None
            else "XAUUSDc"
        )
        saved_symbol = None
        try:
            if hasattr(store, "get_selected_symbol"):
                saved_symbol = store.get_selected_symbol()
        except Exception:
            pass
        if saved_symbol and str(saved_symbol).strip():
            self._selected_symbol = str(saved_symbol).strip()
        else:
            self._selected_symbol = self._configured_symbol
        self.recovery_complete = False
        self.recovery_error: str | None = None
        self.bypass_daily_loss: bool = False
        self._active_symbols: set[str] = set(LIVE_SYMBOLS)
        self._specs: dict[str, SymbolSpec] = {}
        self._quotes: dict[str, Quote] = {}
        self._paper_tp_extensions: dict[str, int] = {}
        self._paper_tp_ext_attempts: dict[str, int] = {}
        self._paper_partial_done: set[str] = set()
        self._paper_defensive_locked: set[str] = set()
        self._paper_initial_risks: dict[str, Decimal] = {}
        self._lifecycle_hydrated: set[str] = set()
        self._cached_15m_frames: dict[str, tuple[float, Any]] = {}
        self._lock = threading.RLock()

    def _ensure_lifecycle_containers(self) -> None:
        if getattr(self, "_paper_initial_risks", None) is None:
            self._paper_initial_risks = {}
        if getattr(self, "_paper_tp_extensions", None) is None:
            self._paper_tp_extensions = {}
        if getattr(self, "_paper_tp_ext_attempts", None) is None:
            self._paper_tp_ext_attempts = {}
        if getattr(self, "_paper_partial_done", None) is None:
            self._paper_partial_done = set()
        if getattr(self, "_paper_defensive_locked", None) is None:
            self._paper_defensive_locked = set()

    def _hydrate_paper_lifecycle(self, position_id: str) -> None:
        self._ensure_lifecycle_containers()
        hydrated = getattr(self, "_lifecycle_hydrated", None)
        if hydrated is None:
            hydrated = set()
            self._lifecycle_hydrated = hydrated
        if position_id in hydrated:
            return
        loader = getattr(self.store, "get_position_lifecycle", None)
        if not callable(loader):
            hydrated.add(position_id)
            return
        try:
            row = loader(position_id)
        except Exception as exc:
            logger.warning(
                "Không thể khôi phục trạng thái vòng đời vị thế %s từ SQLite: %s",
                position_id,
                exc,
            )
            return
        if isinstance(row, dict) and row:
            if row.get("partial_tp_done"):
                self._paper_partial_done.add(position_id)
            if row.get("defensive_locked"):
                self._paper_defensive_locked.add(position_id)
            stored_ext = int(row.get("tp_extensions") or 0)
            if stored_ext > int(self._paper_tp_extensions.get(position_id, 0) or 0):
                self._paper_tp_extensions[position_id] = stored_ext
            stored_risk = row.get("initial_risk")
            if (
                stored_risk is not None
                and isinstance(stored_risk, Decimal)
                and stored_risk > Decimal("0")
                and position_id not in self._paper_initial_risks
            ):
                self._paper_initial_risks[position_id] = stored_risk
        hydrated.add(position_id)

    def _persist_paper_lifecycle(self, position_id: str, **fields: Any) -> None:
        saver = getattr(self.store, "save_position_lifecycle", None)
        if not callable(saver):
            return
        try:
            saver(position_id, **fields)
        except Exception as exc:
            logger.warning("Không lưu được trạng thái vòng đời vị thế %s: %s", position_id, exc)

    def _capture_initial_risk(self, position: PaperPosition) -> Decimal | None:
        self._hydrate_paper_lifecycle(position.position_id)
        existing = self._paper_initial_risks.get(position.position_id)
        if existing is not None and existing > Decimal("0"):
            return existing
        if position.stop_loss <= Decimal("0"):
            return None
        if position.side == "buy" and position.stop_loss < position.entry_price:
            risk_val = position.entry_price - position.stop_loss
            self._paper_initial_risks[position.position_id] = risk_val
            self._persist_paper_lifecycle(position.position_id, initial_risk=risk_val)
            return risk_val
        if position.side == "sell" and position.stop_loss > position.entry_price:
            risk_val = position.stop_loss - position.entry_price
            self._paper_initial_risks[position.position_id] = risk_val
            self._persist_paper_lifecycle(position.position_id, initial_risk=risk_val)
            return risk_val
        return None

    def _clear_paper_position_tracking(self, position_id: str) -> None:
        getattr(self, "_lifecycle_hydrated", set()).discard(position_id)
        getattr(self, "_paper_initial_risks", {}).pop(position_id, None)
        getattr(self, "_paper_tp_extensions", {}).pop(position_id, None)
        getattr(self, "_paper_tp_ext_attempts", {}).pop(position_id, None)
        getattr(self, "_paper_partial_done", set()).discard(position_id)
        getattr(self, "_paper_defensive_locked", set()).discard(position_id)

    @staticmethod
    def _paper_be_offset(symbol: str, spec: SymbolSpec) -> Decimal:
        sym_up = symbol.strip().upper()
        if any(
            c in sym_up
            for c in ("BTC", "ETH", "XAU", "GOLD", "JPY", "EUR", "GBP", "AUD", "NZD", "USD", "USTEC", "NAS100", "USOIL", "WTI")
        ):
            return Decimal(str(get_risk_profile(sym_up).be_offset))
        return max(spec.tick_size * Decimal("20"), Decimal("0.00020"))

    @staticmethod
    def _paper_opposing_htf_levels(symbol: str, side: Side, htf_frame: Any = None, at_utc: Any = None) -> list[float]:
        try:
            opp_side = "sell" if side == "buy" else "buy"
            pools = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
            at_ts = pd.to_datetime(at_utc, utc=True, errors="coerce") if at_utc is not None else None
            if at_ts is not None and pd.isna(at_ts):
                at_ts = None
            out: list[float] = []
            for p in pools:
                if getattr(p, "side", None) != opp_side:
                    continue
                if str(getattr(p, "kind", "")).lower() not in liquidity_context.MACRO_WALL_KINDS:
                    continue
                f_at = getattr(p, "formed_at", None)
                if at_ts is not None and f_at is not None:
                    f_ts = pd.to_datetime(f_at, utc=True, errors="coerce")
                    if not pd.isna(f_ts) and f_ts >= at_ts:
                        continue
                px = float(p.price)
                if math.isfinite(px) and px > 0.0:
                    out.append(px)
            return out
        except Exception:
            return []

    def _get_ohlcv_store_cached(self, ohlcv_dir: str) -> Any:
        from .ohlcv_store import ParquetOHLCVStore

        cache = getattr(self, "_ohlcv_store_cache", None)
        if cache is None:
            cache = {}
            self._ohlcv_store_cache = cache
        key = str(ohlcv_dir)
        store_obj = cache.get(key)
        if store_obj is None:
            store_obj = ParquetOHLCVStore(ohlcv_dir)
            cache[key] = store_obj
        return store_obj

    def _get_paper_momentum_frame(self, symbol: str, origin: str = "manual", ref_time_msc: int | None = None) -> Any:
        sym_key = symbol.strip().casefold()
        now_mono = time.monotonic()
        direct_cached = self._cached_15m_frames.get(sym_key)
        if direct_cached is not None and (now_mono - direct_cached[0]) < 15.0:
            return direct_cached[1]

        target_tf = "15min"
        flow_tag = ""
        orig_low = str(origin or "").strip().lower()
        if orig_low.startswith("auto_") and orig_low not in ("auto_smc", "auto_l1", "auto_l2"):
            flow_tag = orig_low[5:].upper()
        elif self.isolated_paper_label:
            flow_tag = str(self.isolated_paper_label).split("_", 1)[0].strip().upper()
        elif orig_low in ("auto_smc", "auto_l1", "auto"):
            flow_tag = "SMC"
        elif orig_low == "auto_l2":
            flow_tag = "L2"

        tf_cache = getattr(self, "_paper_target_tf_cache", None)
        if tf_cache is None:
            tf_cache = {}
            self._paper_target_tf_cache = tf_cache
        tf_cache_key = f"{sym_key}:{flow_tag}"
        owner_runner = getattr(self, "_owner_runner", None)
        owner_tf = str(getattr(getattr(owner_runner, "config", None), "trigger_tf", "") or "").strip()
        if owner_tf:
            target_tf = owner_tf
            tf_cache[tf_cache_key] = (now_mono, target_tf)
        elif flow_tag:
            try:
                from .configs import core_slot_flow_id
                from .experimental_flows import read_db_flow_overrides_readonly

                s1_tag = core_slot_flow_id(symbol, 1).upper()
                s2_tag = core_slot_flow_id(symbol, 2).upper()
                core_s1_tags = {"SMC", "L1", s1_tag}
                core_s2_tags = {"L2", s2_tag}
                eff_fid = s1_tag if flow_tag in ("SMC", "L1") else (s2_tag if flow_tag == "L2" else flow_tag)

                exp_mgr = getattr(self, "experimental_flows", None) or getattr(self, "_experimental_flows", None)
                runners = getattr(exp_mgr, "runners", None) if exp_mgr is not None else None
                runner_obj = runners.get(eff_fid) if isinstance(runners, dict) else None
                runner_tf = str(getattr(getattr(runner_obj, "config", None), "trigger_tf", "") or "").strip()

                if runner_tf:
                    target_tf = runner_tf
                    tf_cache[tf_cache_key] = (now_mono, target_tf)
                else:
                    cached_tf_entry = tf_cache.get(tf_cache_key)
                    if cached_tf_entry is not None and (now_mono - cached_tf_entry[0]) < 15.0:
                        target_tf = cached_tf_entry[1]
                    else:
                        raw_db = getattr(self.store, "db_path", None)
                        main_db = (
                            (Path(raw_db).parent / "paper_trading.sqlite3")
                            if (raw_db is not None and str(raw_db) != ":memory:")
                            else None
                        )
                        db_exp_tf = ""
                        if main_db is not None and main_db.exists():
                            ov_map = read_db_flow_overrides_readonly(main_db)
                            ov_row = ov_map.get(eff_fid)
                            if isinstance(ov_row, dict) and ov_row.get("trigger_tf"):
                                db_exp_tf = str(ov_row["trigger_tf"]).strip()

                        eff_direct = self.effective_config_snapshot.get(eff_fid) if eff_fid else None
                        if flow_tag not in (core_s1_tags | core_s2_tags):
                            cand_tf = db_exp_tf or (
                                eff_direct.config.trigger_tf if (eff_direct is not None and eff_direct.config.trigger_tf) else ""
                            )
                            if cand_tf:
                                target_tf = cand_tf
                        elif flow_tag in core_s2_tags:
                            cand_tf = db_exp_tf
                            if not cand_tf and hasattr(self.store, "has_symbol_auto_state") and self.store.has_symbol_auto_state(symbol):
                                st = self.store.get_auto_state(symbol)
                                cand_tf = str(getattr(st, "l2_trigger_tf", None) or getattr(st, "trigger_tf", "") or "").strip()
                            if not cand_tf and main_db is not None and main_db.exists():
                                cand_tf = _read_symbol_auto_tf_readonly(main_db, symbol, 2)
                            if not cand_tf and eff_direct is not None and eff_direct.config.trigger_tf:
                                cand_tf = eff_direct.config.trigger_tf
                            if not cand_tf:
                                prof = get_symbol_profile(symbol)
                                if prof is not None:
                                    cand_tf = str(getattr(prof, "l2_trigger_tf", None) or getattr(prof, "trigger_tf", "") or "").strip()
                            if cand_tf:
                                target_tf = cand_tf
                        else:
                            cand_tf = db_exp_tf
                            if not cand_tf and hasattr(self.store, "has_symbol_auto_state") and self.store.has_symbol_auto_state(symbol):
                                st = self.store.get_auto_state(symbol)
                                cand_tf = str(getattr(st, "trigger_tf", "") or "").strip()
                            if not cand_tf and main_db is not None and main_db.exists():
                                cand_tf = _read_symbol_auto_tf_readonly(main_db, symbol, 1)
                            if not cand_tf and eff_direct is not None and eff_direct.config.trigger_tf:
                                cand_tf = eff_direct.config.trigger_tf
                            if not cand_tf:
                                prof = get_symbol_profile(symbol)
                                if prof is not None:
                                    cand_tf = str(getattr(prof, "trigger_tf", "") or "").strip()
                            if cand_tf:
                                target_tf = cand_tf
                        tf_cache[tf_cache_key] = (now_mono, target_tf)
            except Exception:
                target_tf = "15min"

        plain_cache_key = f"{sym_key}:{target_tf}"
        plain_cached = self._cached_15m_frames.get(plain_cache_key)
        if plain_cached is not None and (now_mono - plain_cached[0]) < 15.0:
            return plain_cached[1]

        import pandas as _pd
        from .experimental_flows import TIMEFRAMES as _EXP_TIMEFRAMES

        eff_ref_msc = int(ref_time_msc) if (ref_time_msc is not None and int(ref_time_msc) > 0) else int(time.time() * 1000)
        tf_delta = _EXP_TIMEFRAMES.get(target_tf, _pd.Timedelta(minutes=15))
        tf_ms = max(1, int(tf_delta.total_seconds() * 1000))
        key_prefix = f"{sym_key}:{target_tf}:"
        bucket_cache_key = f"{key_prefix}{eff_ref_msc // tf_ms}"
        cached = self._cached_15m_frames.get(bucket_cache_key)
        if cached is not None and (now_mono - cached[0]) < 15.0:
            return cached[1]

        ref_ts = _pd.Timestamp(eff_ref_msc, unit="ms", tz="UTC")
        ohlcv_dir = getattr(getattr(self.market_data, "settings", None), "ohlcv_dir", "data/ohlcv")
        ohlcv_store = self._get_ohlcv_store_cached(ohlcv_dir)
        frame = None
        for tf_try in ([target_tf, "15min"] if target_tf != "15min" else ["15min"]):
            try:
                raw_frame = ohlcv_store.load_frame(tf_try, symbol)
                tf_try_delta = _EXP_TIMEFRAMES.get(tf_try, _pd.Timedelta(minutes=15))
                needs_fetch = raw_frame is None or getattr(raw_frame, "empty", True) or len(raw_frame) < 14
                if not needs_fetch and "datetime" in raw_frame.columns and tf_try in _EXP_TIMEFRAMES:
                    dt_probe = _pd.to_datetime(raw_frame["datetime"], utc=True, errors="coerce")
                    closed_probe = raw_frame.loc[dt_probe + tf_try_delta <= ref_ts]
                    if len(closed_probe) < 14:
                        needs_fetch = True
                    else:
                        latest_closed_end = (dt_probe.loc[closed_probe.index].max() + tf_try_delta)
                        if (ref_ts - latest_closed_end) > tf_try_delta:
                            needs_fetch = True
                if needs_fetch:
                    fetch_sync = getattr(self.market_data, "fetch_rates_sync", None)
                    if callable(fetch_sync):
                        fetched = fetch_sync(symbol, tf_try, count=65)
                        if fetched is not None and not getattr(fetched, "empty", True):
                            raw_frame = fetched
                if raw_frame is not None and not getattr(raw_frame, "empty", True):
                    cand_frame = None
                    if "datetime" in raw_frame.columns and tf_try in _EXP_TIMEFRAMES:
                        dt_col = _pd.to_datetime(raw_frame["datetime"], utc=True, errors="coerce")
                        if dt_col.notna().any() and dt_col.min() <= ref_ts:
                            closed_only = raw_frame.loc[dt_col + tf_try_delta <= ref_ts]
                            if len(closed_only) >= 14:
                                cand_frame = closed_only.tail(60).reset_index(drop=True)
                    elif len(raw_frame) >= 14:
                        cand_frame = raw_frame.tail(60).reset_index(drop=True)
                    if cand_frame is not None and len(cand_frame) >= 14:
                        frame = cand_frame
                        break
            except Exception:
                continue
        if frame is not None and not getattr(frame, "empty", True):
            for stale_k in [k for k in self._cached_15m_frames if k.startswith(key_prefix)]:
                self._cached_15m_frames.pop(stale_k, None)
            self._cached_15m_frames[bucket_cache_key] = (now_mono, frame)
        return frame

    @property
    def selected_symbol(self) -> str:
        return self._selected_symbol

    @property
    def active_symbols(self) -> set[str]:
        return set(self._active_symbols)

    def is_symbol_active(self, symbol: str) -> bool:
        canonical = symbol.strip().casefold()
        if canonical in {s.casefold() for s in self._active_symbols}:
            return True
        return canonical == self.selected_symbol.casefold()

    async def recover(self) -> None:
        if not self.isolated_paper_label:
            self.store.initialize()
        try:
            if hasattr(self.store, "get_account"):
                acc_obj = self.store.get_account()
                cand_ccy = getattr(acc_obj, "currency", None)
                if isinstance(cand_ccy, str) and cand_ccy.strip():
                    self.account_currency = cand_ccy.strip().upper()
        except Exception:
            pass
        auto_state = self.store.get_auto_state()
        self.bypass_daily_loss = getattr(auto_state, "bypass_daily_loss", False)
        positions = self.store.get_open_positions()
        configured_symbol = self._configured_symbol
        try:
            specs = self._refresh_specs()
        except Exception as exc:
            self.recovery_error = str(exc) if positions else None
            self.recovery_complete = not positions
            if positions:
                logger.warning("Không lấy được metadata MT5 khi phục hồi: %s", exc)
            return

        saved_symbol = self.store.get_selected_symbol()
        requested_symbol = (
            saved_symbol.strip()
            if saved_symbol and saved_symbol.strip()
            else configured_symbol
        )
        selected = self._specs.get(requested_symbol.casefold())
        if selected is None or self._symbol_error(selected) is not None:
            selected = self._specs.get(configured_symbol.casefold())
            if selected is None or self._symbol_error(selected) is not None:
                selected = next(
                    (spec for spec in specs if self._symbol_error(spec) is None),
                    None,
                )
        if selected is None:
            self.recovery_complete = False
            self.recovery_error = "Không có symbol MT5 nào được hỗ trợ để giao dịch."
            self._update_watchlist(positions)
            return

        if positions:
            open_symbols = {p.symbol.casefold() for p in positions}
            if selected.symbol.casefold() not in open_symbols:
                first_open = next((p.symbol for p in positions if p.symbol.casefold() in self._specs), None)
                if first_open:
                    selected = self._specs[first_open.casefold()]
        elif not self.isolated_paper_label:
            quote = self.market_data.get_latest_quote(selected.symbol)
            age = self.market_data.get_quote_age_seconds(selected.symbol) if quote else None
            if age is None or age > 30.0:
                for alt_sym in getattr(self, "_active_symbols", ()):
                    if alt_sym.casefold() != selected.symbol.casefold() and alt_sym.casefold() in self._specs:
                        alt_quote = self.market_data.get_latest_quote(alt_sym)
                        alt_age = self.market_data.get_quote_age_seconds(alt_sym) if alt_quote else None
                        if alt_age is not None and alt_age < 10.0:
                            logger.info(
                                "Symbol %s thị trường đóng cửa (báo giá cũ %.1fs). Tự động chuyển sang %s đang hoạt động.",
                                selected.symbol, age or -1, alt_sym
                            )
                            selected = self._specs[alt_sym.casefold()]
                            break

        self.store.save_selected_symbol(selected.symbol)
        self._selected_symbol = selected.symbol
        if not self.isolated_paper_label and hasattr(self.market_data, "settings") and self.market_data.settings is not None:
            self.market_data.settings.symbol = selected.symbol

        self._update_watchlist(positions)
        if not positions:
            self.recovery_complete = True
            self.recovery_error = None
            return

        self.recovery_complete = False
        self.recovery_error = None
        try:
            replay_symbols = {position.symbol for position in positions}
            for position in positions:
                spec = self._get_supported_spec(position.symbol)
                replay_symbols.update(self._conversion_symbols_for_spec(spec))
            if not self.isolated_paper_label:
                self.market_data.set_watchlist(replay_symbols | {self.selected_symbol})

            end_msc = int(time.time() * 1000)
            earliest_opened = min(position.opened_at_msc for position in positions)
            iterators: dict[str, Any] = {}
            heap: list[tuple[int, int, str, Quote]] = []
            sequence = 0
            for symbol in sorted(replay_symbols):
                cursor = self.store.get_tick_cursor(symbol)
                start_msc = self._cursor_time_msc(cursor) if cursor else earliest_opened
                start_msc = max(start_msc, earliest_opened)
                if start_msc > end_msc:
                    continue
                iterator = self.market_data.replay_ticks(
                    symbol,
                    start_msc,
                    cursor,
                    end_msc,
                )
                iterators[symbol] = iterator
                try:
                    quote = await anext(iterator)
                except StopAsyncIteration:
                    continue
                heapq.heappush(heap, (quote.time_msc, sequence, symbol, quote))
                sequence += 1

            last_quotes: dict[str, Quote] = {}
            replayed = 0
            while heap:
                _, _, symbol, quote = heapq.heappop(heap)
                self.process_tick(quote, persist_cursor=False, update_watchlist=False, is_replay=True)
                last_quotes[symbol] = quote
                replayed += 1
                if replayed % 5_000 == 0:
                    for sym_k, q_last in last_quotes.items():
                        self.store.set_tick_cursor(sym_k, q_last.cursor)
                    if not self.store.get_open_positions():
                        break
                iterator = iterators[symbol]
                try:
                    next_quote = await anext(iterator)
                except StopAsyncIteration:
                    continue
                heapq.heappush(heap, (next_quote.time_msc, sequence, symbol, next_quote))
                sequence += 1
            for sym_k, q_last in last_quotes.items():
                self.store.set_tick_cursor(sym_k, q_last.cursor)
        except (HistoryUnavailableError, PaperTradingError, TradingUnavailableError) as exc:
            self.recovery_error = str(exc)
            self.recovery_complete = False
            logger.warning("Phục hồi paper trading chưa hoàn tất: %s", exc)
            return

        self.recovery_complete = True
        self.recovery_error = None
        self._update_watchlist()

    def select_symbol(self, symbol: str) -> None:
        requested = symbol.strip()
        if not requested:
            raise PaperTradingError("Symbol không được để trống.")
        if not self._specs:
            self._refresh_specs()
        spec = self._get_supported_spec(requested)
        self.store.save_selected_symbol(spec.symbol)
        self._selected_symbol = spec.symbol
        if hasattr(self.market_data, "settings") and self.market_data.settings is not None:
            self.market_data.settings.symbol = spec.symbol
        self._update_watchlist()

    def current_equity(self, quote_override: Quote | None = None) -> Decimal:
        account = self.store.get_account()
        unrealized = Decimal("0")
        for position in self.store.get_open_positions():
            spec = self._get_supported_spec(position.symbol)
            quote = (
                quote_override
                if quote_override is not None
                and position.symbol.casefold() == quote_override.symbol.casefold()
                else self._fresh_quote(position.symbol)
            )
            profit_to_usd = self._currency_to_account(
                spec.currency_profit,
                quote.time_msc,
                live=True,
            )
            unrealized += unrealized_pnl(position, quote, spec, profit_to_usd)
        return account.balance + unrealized

    def equity_at(self, timestamp_msc: int) -> Decimal:
        if isinstance(timestamp_msc, bool) or not isinstance(timestamp_msc, int) or timestamp_msc < 0:
            raise TradingUnavailableError("Historical equity timestamp is invalid.")

        try:
            self._refresh_specs()
            historical_balance = self.store.get_account().balance
            historical_balance -= sum(
                (
                    trade.realized_pnl
                    for trade in self.store.get_history_closed_since(timestamp_msc + 1)
                ),
                Decimal("0"),
            )
            partial_adjuster = getattr(self.store, "partial_pnl_adjustment_after", None)
            if callable(partial_adjuster):
                adjustment = partial_adjuster(timestamp_msc)
                if isinstance(adjustment, Decimal):
                    historical_balance -= adjustment
            floating = Decimal("0")
            for position in self.store.get_positions_active_at(timestamp_msc):
                spec = self._get_supported_spec(position.symbol)
                quote = self._historical_quote(spec.symbol, timestamp_msc)
                for conversion_symbol in self._conversion_symbols_for_spec(spec):
                    self._historical_quote(conversion_symbol, timestamp_msc)
                profit_to_usd = self._currency_to_account(
                    spec.currency_profit,
                    timestamp_msc,
                    live=False,
                )
                floating += unrealized_pnl(position, quote, spec, profit_to_usd)
            return historical_balance + floating
        except (PaperTradingError, TradingUnavailableError, MarketDataError):
            raise
        except Exception as exc:
            raise TradingUnavailableError(
                f"Historical equity reconstruction failed: {exc}"
            ) from exc

    def open_position_with_risk(
        self,
        symbol: str,
        side: Side,
        stop_loss: Decimal,
        take_profit: Decimal,
        origin: str = "auto_smc",
        risk_fraction: Decimal | None = None,
    ) -> PaperPosition:
        requested = symbol.strip()
        if not self.is_symbol_active(requested):
            raise PaperTradingError(
                f"Yêu cầu giao dịch phải khớp symbol đang được chọn ({self.selected_symbol}) hoặc active ({self._active_symbols})."
            )
        spec = self._get_supported_spec(requested)
        quote = self._fresh_quote(spec.symbol)
        self._require_daily_loss_allowed(quote.time_msc, quote=quote)
        profit_to_usd = self._currency_to_account(
            spec.currency_profit,
            quote.time_msc,
            live=True,
        )
        snapped_sl = _snap_price(stop_loss, spec)
        snapped_tp = _snap_price(take_profit, spec)
        eff_risk_frac = (
            risk_fraction
            if (
                isinstance(risk_fraction, Decimal)
                and risk_fraction.is_finite()
                and risk_fraction > Decimal("0")
            )
            else TRADE_RISK_FRACTION
        )
        volume = size_volume_for_risk(
            side,
            entry_price(side, quote),
            snapped_sl,
            self.current_equity(),
            eff_risk_frac,
            spec,
            profit_to_usd,
        )
        return self.open_position(
            spec.symbol,
            side,
            volume,
            snapped_sl,
            snapped_tp,
            origin=origin,
        )

    def _historical_quote(self, symbol: str, timestamp_msc: int) -> Quote:
        timestamp = datetime.fromtimestamp(timestamp_msc / 1000, timezone.utc)
        store = ParquetTickStore(self.market_data.settings.parquet_dir)
        frame = store.load_range_sync(
            symbol,
            timestamp - timedelta(days=7),
            timestamp,
        )
        if frame.empty:
            raise TradingUnavailableError(
                f"Historical quote for {symbol} is unavailable at the daily baseline."
            )
        frame = frame.loc[frame["time_msc"] <= timestamp_msc]
        if frame.empty:
            raise TradingUnavailableError(
                f"Historical quote for {symbol} is unavailable at the daily baseline."
            )
        row = frame.iloc[-1]
        quote_time = int(row["time_msc"])
        if timestamp_msc - quote_time > int(MAX_QUOTE_AGE_SECONDS * 1000):
            raise TradingUnavailableError(
                f"Historical quote for {symbol} is too old to verify daily equity."
            )
        quote = Quote(
            symbol=symbol,
            time_msc=quote_time,
            bid=Decimal(str(row["bid"])),
            ask=Decimal(str(row["ask"])),
            cursor=json.dumps(
                {
                    "time_msc": quote_time,
                    "bid": str(row["bid"]),
                    "ask": str(row["ask"]),
                },
                sort_keys=True,
                separators=(",", ":"),
            ),
        )
        self._quotes[symbol] = quote
        self._quotes[symbol.casefold()] = quote
        return quote

    def _require_daily_loss_allowed(
        self, reference_msc: int, *, quote: Quote | None = None
    ) -> None:
        if getattr(self, "bypass_daily_loss", False):
            return
        start_dt, next_dt, checkpoint_key = get_current_session_checkpoint(reference_msc)
        state = self.store.get_auto_state()
        if getattr(state, "bypass_daily_loss", False) is True:
            return
        baseline = state.baseline_equity
        if state.baseline_date != checkpoint_key or baseline is None:
            boundary_msc = int(start_dt.timestamp() * 1000)
            try:
                baseline = self.equity_at(boundary_msc)
            except Exception:
                if self.isolated_paper_label:
                    baseline = self.current_equity(quote_override=quote)
                else:
                    raise
            if not isinstance(baseline, Decimal) or not baseline.is_finite() or baseline <= 0:
                raise TradingUnavailableError("Daily baseline equity is invalid.")
            from dataclasses import replace as _dc_replace
            self.store.save_auto_state(
                _dc_replace(
                    state,
                    baseline_date=checkpoint_key,
                    baseline_equity=baseline,
                )
            )
        cur_eq = self.current_equity(quote_override=quote)
        if daily_loss_reached(baseline, cur_eq, DAILY_LOSS_FRACTION):
            raise PaperTradingError(
                f"Đã chạm ngưỡng cắt lỗ ngày ({DAILY_LOSS_FRACTION * Decimal('100'):.1f}%): equity={cur_eq}, baseline={baseline}."
            )

    def set_bypass_daily_loss(self, bypass: bool, reset_capital: bool = True) -> None:
        with self._lock:
            self.bypass_daily_loss = bool(bypass)
            state = self.store.get_auto_state()
            now_iso = datetime.now(timezone.utc).astimezone(HCM).date().isoformat()
            if bypass and reset_capital:
                self.store.reset_balance_and_baseline(
                    new_balance=Decimal("500"),
                    baseline_date=now_iso,
                )
            from dataclasses import replace as _dc_replace
            self.store.save_auto_state(
                _dc_replace(
                    state,
                    baseline_date=now_iso if (bypass and reset_capital) else state.baseline_date,
                    baseline_equity=Decimal("500") if (bypass and reset_capital) else state.baseline_equity,
                    bypass_daily_loss=bool(bypass),
                )
            )

    def preview_order(
        self,
        symbol: str,
        side: Side,
        volume: Decimal,
        stop_loss: Decimal | None = None,
        take_profit: Decimal | None = None,
    ) -> OrderPreview:
        self._require_ready_to_trade()
        requested = symbol.strip()
        if not self.is_symbol_active(requested):
            raise PaperTradingError(
                f"Yêu cầu giao dịch phải khớp symbol đang được chọn ({self.selected_symbol}) hoặc active ({self._active_symbols})."
            )
        spec = self._get_supported_spec(requested)
        quote = self._fresh_quote(spec.symbol)
        self._require_daily_loss_allowed(quote.time_msc, quote=quote)
        margin_to_usd = self._currency_to_account(
            spec.currency_margin,
            quote.time_msc,
            live=True,
        )
        executable_price = entry_price(side, quote)
        default_sl, default_tp = _default_manual_sl_tp(side, executable_price, spec)
        resolved_sl = default_sl if stop_loss is None else stop_loss
        resolved_tp = default_tp if take_profit is None else take_profit
        account = self.store.get_account()
        summary = self.account_summary()
        validate_open_order(
            side,
            volume,
            resolved_sl,
            resolved_tp,
            quote,
            spec,
            summary.margin_available,
            margin_to_usd,
            leverage=account.leverage,
        )
        margin = required_margin(
            spec,
            executable_price,
            volume,
            account.leverage,
            margin_to_usd,
        )
        return OrderPreview(
            symbol=spec.symbol,
            side=side,
            volume=volume,
            entry_price=executable_price,
            margin_required=margin,
            margin_available=summary.margin_available,
            stop_loss=resolved_sl,
            take_profit=resolved_tp,
        )

    def open_position(
        self,
        symbol: str,
        side: Side,
        volume: Decimal,
        stop_loss: Decimal | None = None,
        take_profit: Decimal | None = None,
        origin: str = "manual",
    ) -> PaperPosition:
        with self._lock:
            preview = self.preview_order(symbol, side, volume, stop_loss, take_profit)
            quote = self._fresh_quote(preview.symbol)
            assert preview.stop_loss is not None and preview.take_profit is not None
            position = PaperPosition(
                position_id=str(uuid4()),
                symbol=preview.symbol,
                side=side,
                volume=volume,
                entry_price=preview.entry_price,
                stop_loss=preview.stop_loss,
                take_profit=preview.take_profit,
                opened_at_msc=quote.time_msc,
                margin_used=preview.margin_required,
            )
            self.store.open_position(position, cursor=quote.cursor, origin=origin)
            self._capture_initial_risk(position)
            self._update_watchlist()
            if origin != "manual":
                self._notify_position_opened(position, origin)
            return position

    def _close_position_in_store(
        self,
        position_id: str,
        trade: PaperTrade,
        *,
        close_note: str | None = None,
        close_meta: dict[str, Any] | None = None,
    ) -> None:
        eff_ccy = str(getattr(self, "account_currency", "USD") or "USD").strip().upper() or "USD"
        eff_src = str((close_meta or {}).get("close_source") or "").strip() or None
        try:
            self.store.close_position(
                position_id,
                trade,
                close_note=close_note,
                close_meta=close_meta,
                pnl_currency=eff_ccy,
            )
            return
        except TypeError:
            pass
        if close_note is not None or close_meta:
            try:
                self.store.close_position(
                    position_id,
                    trade,
                    close_note=close_note,
                    close_meta=close_meta,
                )
                return
            except TypeError:
                pass
        self.store.close_position(position_id, trade)
        save_note_fn = getattr(self.store, "save_close_note", None)
        if callable(save_note_fn) and close_note:
            save_note_fn(
                position_id,
                close_note=close_note,
                close_source=eff_src or "manual",
                close_reason_code=(close_meta or {}).get("close_reason_code"),
                ai_score=(close_meta or {}).get("ai_score"),
                review_id=(close_meta or {}).get("review_id"),
                model=(close_meta or {}).get("model"),
                closed_at_msc=trade.closed_at_msc,
            )

    def close_position(
        self,
        position_id: str,
        *,
        close_note: str | None = None,
        close_meta: dict[str, Any] | None = None,
    ) -> PaperTrade:
        with self._lock:
            position = next(
                (
                    candidate
                    for candidate in self.store.get_open_positions()
                    if candidate.position_id == position_id
                ),
                None,
            )
            if position is None:
                if any(
                    trade.position.position_id == position_id
                    for trade in self.store.get_history(limit=10_000)
                ):
                    raise PositionAlreadyClosedError("Position has already been closed.")
                raise PositionNotFoundError("Open position was not found.")

            quote = self._fresh_quote(position.symbol)
            spec = self._get_supported_spec(position.symbol)
            profit_to_usd = self._currency_to_account(
                spec.currency_profit,
                quote.time_msc,
                live=True,
            )
            realized = unrealized_pnl(position, quote, spec, profit_to_usd)
            close_price = quote.bid if position.side == "buy" else quote.ask
            trade = PaperTrade(
                position=position,
                exit_price=close_price,
                closed_at_msc=quote.time_msc,
                reason="manual",
                realized_pnl=realized,
            )
            eff_note = str(close_note or (close_meta or {}).get("close_note") or "").strip() or None
            eff_src = str((close_meta or {}).get("close_source") or "").strip() or None
            self._close_position_in_store(
                position_id,
                trade,
                close_note=eff_note,
                close_meta=close_meta,
            )
            self._clear_paper_position_tracking(position_id)
            self.store.set_tick_cursor(position.symbol, quote.cursor)
            self._update_watchlist()
            self._notify_position_closed(trade, close_note=eff_note, close_source=eff_src)
            return trade

    def process_tick(
        self,
        quote: Quote,
        *,
        persist_cursor: bool = True,
        update_watchlist: bool = True,
        is_replay: bool = False,
    ) -> None:
        with self._lock:
            self._quotes[quote.symbol] = quote
            self._quotes[quote.symbol.casefold()] = quote
            position_mutated = False
            try:
                open_positions = self.store.get_open_positions()
                try:
                    origins_map = (
                        self.store.get_position_origins_bulk([p.position_id for p in open_positions])
                        if open_positions and hasattr(self.store, "get_position_origins_bulk")
                        else {}
                    )
                except Exception:
                    origins_map = {}
                for position in open_positions:
                    if position.symbol.casefold() != quote.symbol.casefold():
                        continue
                    exit_result = protective_exit(position, quote)
                    if exit_result is not None:
                        exit_price, reason = exit_result
                        spec = self._get_supported_spec(position.symbol)
                        profit_to_usd = self._currency_to_account(
                            spec.currency_profit,
                            quote.time_msc,
                            live=not is_replay,
                        )
                        pnl = unrealized_pnl(position, quote, spec, profit_to_usd)
                        self._hydrate_paper_lifecycle(position.position_id)
                        had_partial = position.position_id in getattr(self, "_paper_partial_done", set())
                        part_pnl_acc = Decimal("0")
                        lc_loader = getattr(self.store, "get_position_lifecycle", None)
                        if callable(lc_loader):
                            try:
                                lc_row = lc_loader(position.position_id)
                                if isinstance(lc_row, dict):
                                    if lc_row.get("partial_tp_done"):
                                        had_partial = True
                                    raw_pp = lc_row.get("partial_realized_pnl")
                                    if isinstance(raw_pp, Decimal):
                                        part_pnl_acc = raw_pp
                            except Exception:
                                pass
                        eff_close_note: str | None = None
                        eff_close_meta: dict[str, Any] | None = None
                        if had_partial and reason == "stop_loss" and (pnl + part_pnl_acc) > Decimal("0"):
                            eff_close_note = "partial_tp_runner_sl"
                            eff_close_meta = {
                                "close_source": "auto",
                                "close_reason_code": "partial_tp_runner_sl",
                                "close_note": "partial_tp_runner_sl",
                            }
                        trade = PaperTrade(
                            position=position,
                            exit_price=exit_price,
                            closed_at_msc=quote.time_msc,
                            reason=reason,
                            realized_pnl=pnl,
                        )
                        self._close_position_in_store(
                            position.position_id,
                            trade,
                            close_note=eff_close_note,
                            close_meta=eff_close_meta,
                        )
                        notify_trade = trade
                        if had_partial and hasattr(self.store, "get_history"):
                            try:
                                for h_tr in self.store.get_history(limit=5):
                                    if h_tr.position.position_id == position.position_id:
                                        notify_trade = h_tr
                                        break
                            except Exception:
                                pass
                        self._clear_paper_position_tracking(position.position_id)
                        position_mutated = True
                        self._notify_position_closed(notify_trade, close_note=eff_close_note)
                        continue

                    if position.position_id in origins_map:
                        raw_origin = origins_map[position.position_id]
                    else:
                        try:
                            raw_origin = self.store.get_position_origin(position.position_id)
                        except Exception:
                            raw_origin = "manual"

                    if (
                        not self.isolated_paper_label
                        and raw_origin == "manual"
                        and not bool(getattr(self._resolve_settings(), "protect_manual_positions", False))
                    ):
                        continue

                    try:
                        spec = self._get_supported_spec(position.symbol)
                        current_price = quote.bid if position.side == "buy" else quote.ask
                        init_risk = self._capture_initial_risk(position)
                        if position.stop_loss > Decimal("0"):
                            be_offset = self._paper_be_offset(position.symbol, spec)
                            triggered, new_sl = check_break_even_trigger(
                                position.side,
                                position.entry_price,
                                position.stop_loss,
                                current_price,
                                offset=be_offset,
                            )
                            be_reason_note: str | None = None
                            if (
                                not triggered
                                and raw_origin != "manual"
                                and (not self.isolated_paper_label or bool(getattr(self, "enable_pre_news_shield", False)))
                            ):
                                shield_map_path = getattr(self, "liquidity_map_path", None)
                                if shield_map_path is None:
                                    raw_store_db = getattr(self.store, "db_path", None)
                                    if raw_store_db is not None and str(raw_store_db) != ":memory:":
                                        cand_map = Path(raw_store_db).parent / "daily_liquidity_map.json"
                                        if cand_map.exists():
                                            shield_map_path = cand_map
                                if (
                                    shield_map_path is not None
                                    or liquidity_context.check_pre_news_shield is not _ORIG_PAPER_PRE_NEWS_SHIELD
                                ):
                                    q_dt = datetime.fromtimestamp(int(quote.time_msc) / 1000.0, timezone.utc)
                                    sh_ok, sh_sl, sh_ev = liquidity_context.check_pre_news_shield(
                                        symbol=position.symbol,
                                        side=position.side,
                                        entry=position.entry_price,
                                        current_sl=position.stop_loss,
                                        current_price=current_price,
                                        initial_risk=init_risk,
                                        be_offset=be_offset,
                                        at_time=q_dt,
                                        map_path=shield_map_path,
                                    )
                                    if sh_ok and sh_sl is not None:
                                        triggered = True
                                        new_sl = sh_sl
                                        be_reason_note = f"Khóa Hòa vốn sớm trước giờ ra tin ({sh_ev})"
                            if triggered and new_sl is not None:
                                snapped_be_sl = _snap_price(new_sl, spec)
                                if position.stop_loss > Decimal("0"):
                                    snapped_be_sl = (
                                        max(position.stop_loss, snapped_be_sl)
                                        if position.side == "buy"
                                        else min(position.stop_loss, snapped_be_sl)
                                    )
                                be_side_ok = (
                                    (snapped_be_sl < current_price)
                                    if position.side == "buy"
                                    else (snapped_be_sl > current_price)
                                )
                                if be_side_ok and snapped_be_sl != position.stop_loss:
                                    self.store.update_position_stop_loss(position.position_id, snapped_be_sl)
                                    position_mutated = True
                                    position = PaperPosition(
                                        position_id=position.position_id,
                                        symbol=position.symbol,
                                        side=position.side,
                                        volume=position.volume,
                                        entry_price=position.entry_price,
                                        stop_loss=snapped_be_sl,
                                        take_profit=position.take_profit,
                                        opened_at_msc=position.opened_at_msc,
                                        margin_used=position.margin_used,
                                    )
                                    logger.info(
                                        "Auto Break-Even: Đã dời SL vị thế %s (%s %s) về hòa vốn %s (giá hiện tại %s).",
                                        position.position_id,
                                        position.side,
                                        position.symbol,
                                        snapped_be_sl,
                                        current_price,
                                    )
                                    if self.isolated_paper_label or raw_origin != "manual":
                                        self._notify_break_even(
                                            position,
                                            snapped_be_sl,
                                            reason_note=be_reason_note,
                                            origin=raw_origin,
                                        )

                        tp_ext_counts = getattr(self, "_paper_tp_extensions", None)
                        if tp_ext_counts is None:
                            tp_ext_counts = {}
                            self._paper_tp_extensions = tp_ext_counts
                        tp_ext_attempts = getattr(self, "_paper_tp_ext_attempts", None)
                        if tp_ext_attempts is None:
                            tp_ext_attempts = {}
                            self._paper_tp_ext_attempts = tp_ext_attempts
                        partial_done_set = getattr(self, "_paper_partial_done", None)
                        if partial_done_set is None:
                            partial_done_set = set()
                            self._paper_partial_done = partial_done_set
                        defensive_locked_set = getattr(self, "_paper_defensive_locked", None)
                        if defensive_locked_set is None:
                            defensive_locked_set = set()
                            self._paper_defensive_locked = defensive_locked_set

                        ext_cnt = int(tp_ext_counts.get(position.position_id, 0) or 0)
                        is_def_locked = position.position_id in defensive_locked_set
                        if position.take_profit > Decimal("0") and ext_cnt < MAX_TP_EXTENSIONS:
                            tp_span = (
                                position.take_profit - position.entry_price
                                if position.side == "buy"
                                else position.entry_price - position.take_profit
                            )
                            fav = (
                                current_price - position.entry_price
                                if position.side == "buy"
                                else position.entry_price - current_price
                            )
                            q_msc = int(getattr(quote, "time_msc", 0) or 0)
                            last_try_msc = int(tp_ext_attempts.get(position.position_id, 0) or 0)
                            throttle_ok = last_try_msc <= 0 or q_msc <= 0 or (q_msc - last_try_msc) >= 10_000
                            if tp_span > Decimal("0") and fav >= tp_span * NEAR_TP_TRIGGER_FRACTION and throttle_ok:
                                if q_msc > 0:
                                    tp_ext_attempts[position.position_id] = q_msc
                                frame_15m = self._get_paper_momentum_frame(position.symbol, origin=raw_origin, ref_time_msc=q_msc)
                                ref_utc = pd.to_datetime(q_msc, unit="ms", utc=True) if q_msc > 0 else None
                                try:
                                    opp_levels = self._paper_opposing_htf_levels(
                                        position.symbol, position.side, htf_frame=frame_15m, at_utc=ref_utc
                                    )
                                except TypeError:
                                    opp_levels = self._paper_opposing_htf_levels(
                                        position.symbol, position.side, htf_frame=frame_15m
                                    )
                                from .lifecycle_contract import (
                                    ACTION_DEFENSIVE_LOCK,
                                    ACTION_EXTEND,
                                    decide_near_tp_action,
                                )
                                from .smc_risk import check_defensive_profit_lock

                                decision = decide_near_tp_action(
                                    side=position.side,
                                    entry=position.entry_price,
                                    current_sl=position.stop_loss,
                                    current_tp=position.take_profit,
                                    current_price=current_price,
                                    frame_15m=frame_15m,
                                    extension_count=ext_cnt,
                                    initial_risk=init_risk,
                                    opposing_levels=opp_levels,
                                    partial_done=(position.position_id in partial_done_set),
                                    defensive_locked=is_def_locked,
                                    current_volume=position.volume,
                                    volume_spec_provider=lambda _s=spec: (_s.volume_min, _s.volume_step),
                                    momentum_ext_fn=check_momentum_tp_extension,
                                    defensive_lock_fn=check_defensive_profit_lock,
                                )
                                if decision.action == ACTION_EXTEND and decision.new_sl is not None and decision.new_tp is not None:
                                    did_partial = decision.wants_partial
                                    part_vol = decision.partial_volume if did_partial else Decimal("0")
                                    rem_vol = decision.remaining_volume if did_partial else position.volume
                                    ext_sl, ext_tp, ext_note = decision.extension_levels(did_partial)

                                    snapped_sl = _snap_price(ext_sl, spec)
                                    if position.stop_loss > Decimal("0"):
                                        snapped_sl = (
                                            max(position.stop_loss, snapped_sl)
                                            if position.side == "buy"
                                            else min(position.stop_loss, snapped_sl)
                                        )
                                    if (position.side == "buy" and snapped_sl >= current_price) or (
                                        position.side == "sell" and snapped_sl <= current_price
                                    ):
                                        snapped_sl = position.stop_loss
                                    snapped_tp = _snap_price(ext_tp, spec)
                                    old_tp = position.take_profit
                                    if did_partial:
                                        profit_to_usd = self._currency_to_account(
                                            spec.currency_profit, quote.time_msc, live=not is_replay
                                        )
                                        part_pos = PaperPosition(
                                            position_id=position.position_id,
                                            symbol=position.symbol,
                                            side=position.side,
                                            volume=part_vol,
                                            entry_price=position.entry_price,
                                            stop_loss=position.stop_loss,
                                            take_profit=position.take_profit,
                                            opened_at_msc=position.opened_at_msc,
                                            margin_used=Decimal("0"),
                                        )
                                        part_pnl = unrealized_pnl(part_pos, quote, spec, profit_to_usd)
                                        self.store.realize_partial_close(
                                            position.position_id,
                                            rem_vol,
                                            part_pnl,
                                            snapped_sl,
                                            snapped_tp,
                                            partial_exit_price=Decimal(str(current_price)),
                                            partial_closed_at_msc=q_msc if q_msc > 0 else None,
                                        )
                                        partial_done_set.add(position.position_id)
                                    else:
                                        self.store.update_position_protection(position.position_id, snapped_sl, snapped_tp)
                                    next_margin = (
                                        (position.margin_used * rem_vol / position.volume)
                                        if (did_partial and position.volume > Decimal("0"))
                                        else position.margin_used
                                    )
                                    position = PaperPosition(
                                        position_id=position.position_id,
                                        symbol=position.symbol,
                                        side=position.side,
                                        volume=rem_vol if did_partial else position.volume,
                                        entry_price=position.entry_price,
                                        stop_loss=snapped_sl,
                                        take_profit=snapped_tp,
                                        opened_at_msc=position.opened_at_msc,
                                        margin_used=next_margin,
                                    )
                                    position_mutated = True
                                    tp_ext_counts[position.position_id] = ext_cnt + 1
                                    self._persist_paper_lifecycle(position.position_id, tp_extensions=ext_cnt + 1)
                                    tp_ext_attempts.pop(position.position_id, None)
                                    pos_origin = (
                                        f"paper_{self.isolated_paper_label}"
                                        if self.isolated_paper_label
                                        else raw_origin
                                    )
                                    if pos_origin != "manual":
                                        settings_obj = self._resolve_settings()
                                        from .notifier import notify_tp_extended

                                        notify_tp_extended(
                                            settings_obj,
                                            position,
                                            old_tp=old_tp,
                                            new_tp=snapped_tp,
                                            new_sl=snapped_sl,
                                            step_note=ext_note,
                                            partial_closed_vol=part_vol if did_partial else None,
                                            remaining_vol=rem_vol if did_partial else None,
                                            origin=pos_origin,
                                        )
                                elif decision.action == ACTION_DEFENSIVE_LOCK and decision.new_sl is not None:
                                    def_sl, def_note = decision.new_sl, decision.note
                                    snapped_def_sl = _snap_price(def_sl, spec)
                                    if position.stop_loss > Decimal("0"):
                                        snapped_def_sl = (
                                            max(position.stop_loss, snapped_def_sl)
                                            if position.side == "buy"
                                            else min(position.stop_loss, snapped_def_sl)
                                        )
                                    def_side_ok = (
                                        (snapped_def_sl < current_price)
                                        if position.side == "buy"
                                        else (snapped_def_sl > current_price)
                                    )
                                    if def_side_ok and snapped_def_sl != position.stop_loss:
                                        self.store.update_position_stop_loss(position.position_id, snapped_def_sl)
                                        position_mutated = True
                                        position = PaperPosition(
                                            position_id=position.position_id,
                                            symbol=position.symbol,
                                            side=position.side,
                                            volume=position.volume,
                                            entry_price=position.entry_price,
                                            stop_loss=snapped_def_sl,
                                            take_profit=position.take_profit,
                                            opened_at_msc=position.opened_at_msc,
                                            margin_used=position.margin_used,
                                        )
                                        defensive_locked_set.add(position.position_id)
                                        self._persist_paper_lifecycle(position.position_id, defensive_locked=True)
                                        tp_ext_attempts.pop(position.position_id, None)
                                        pos_origin = (
                                            f"paper_{self.isolated_paper_label}"
                                            if self.isolated_paper_label
                                            else raw_origin
                                        )
                                        if pos_origin != "manual":
                                            settings_obj = self._resolve_settings()
                                            from .notifier import notify_defensive_profit_lock

                                            notify_defensive_profit_lock(
                                                settings_obj,
                                                position,
                                                new_sl=snapped_def_sl,
                                                note=def_note,
                                                origin=pos_origin,
                                            )
                    except Exception as be_exc:
                        logger.warning("Lỗi xử lý Break-Even/TP-Ext cho vị thế %s: %s", position.position_id, be_exc)

                if (persist_cursor and open_positions) or position_mutated:
                    self.store.set_tick_cursor(quote.symbol, quote.cursor)
            except (PaperTradingError, TradingUnavailableError) as exc:
                self.recovery_complete = False
                self.recovery_error = str(exc)
                raise
            if update_watchlist or position_mutated:
                self._update_watchlist()

    def account_summary(self) -> PaperAccountSummary:
        account = self.store.get_account()
        positions = self.store.get_open_positions()
        unrealized = Decimal("0")
        margin_used = Decimal("0")
        for position in positions:
            quote = self._quote_for_account(position.symbol)
            spec = self._get_supported_spec(position.symbol)
            profit_to_usd = self._currency_to_account(
                spec.currency_profit,
                quote.time_msc,
                live=True,
            )
            unrealized += unrealized_pnl(position, quote, spec, profit_to_usd)
            margin_used += position.margin_used
        equity = account.balance + unrealized
        return PaperAccountSummary(
            balance=account.balance,
            equity=equity,
            margin_used=margin_used,
            margin_available=equity - margin_used,
            leverage=account.leverage,
        )

    def open_positions(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        open_list = self.store.get_open_positions()
        if not open_list:
            return rows
        bulk_fn = getattr(self.store, "get_position_origins_bulk", None)
        origins_map: dict[str, str] | None = None
        if callable(bulk_fn):
            try:
                cand = bulk_fn([p.position_id for p in open_list])
                if isinstance(cand, dict):
                    origins_map = cand
            except Exception:
                origins_map = None
        for position in open_list:
            pnl: Decimal | None = None
            quote_error: str | None = None
            try:
                quote = self._quote_for_account(position.symbol)
                spec = self._get_supported_spec(position.symbol)
                profit_to_usd = self._currency_to_account(
                    spec.currency_profit,
                    quote.time_msc,
                    live=True,
                )
                pnl = unrealized_pnl(position, quote, spec, profit_to_usd)
            except (PaperTradingError, TradingUnavailableError) as exc:
                quote_error = str(exc)
            if origins_map is not None:
                origin = origins_map.get(position.position_id, "manual")
            else:
                try:
                    origin = self.store.get_position_origin(position.position_id)
                except Exception:
                    origin = "manual"
            rows.append(
                {
                    **_position_data(position),
                    "origin": origin,
                    "unrealized_pnl": _decimal_text(pnl) if pnl is not None else None,
                    "quote_error": quote_error,
                }
            )
        return rows

    def pending_orders(self) -> list[dict[str, Any]]:
        return []

    def cancel_pending_order(self, order_id: str) -> dict[str, Any]:
        raise PaperTradingError(f"Không tìm thấy lệnh chờ #{order_id} trong chế độ Paper.")

    def status(self) -> dict[str, Any]:
        quote_age = self.market_data.get_quote_age_seconds(self.selected_symbol)
        quote = self.market_data.get_latest_quote(self.selected_symbol)
        if quote is not None:
            quote_age = self.market_data.get_quote_age_seconds(self.selected_symbol)
        symbol_error = None
        try:
            self._get_supported_spec(self.selected_symbol)
        except (MarketDataError, PaperTradingError) as exc:
            symbol_error = str(exc)
        connection_error = getattr(self.market_data, "connection_error", None)
        recovery_error = self.recovery_error or connection_error
        can_open = (
            self.market_data.connected
            and self.recovery_complete
            and recovery_error is None
            and symbol_error is None
            and quote is not None
            and quote_age is not None
            and quote_age <= MAX_QUOTE_AGE_SECONDS
        )
        from . import tuning_journal
        from .smc_risk import compute_open_portfolio_risk, get_risk_controls_manifest

        open_risk: dict[str, Any] | None = None
        try:
            positions = self.store.get_open_positions()
            acc_ccy = str(getattr(self, "account_currency", "USD") or "USD").strip().upper()
            eq_usd: Decimal | None = None
            try:
                eq_usd = self.current_equity()
            except Exception:
                try:
                    eq_usd = self.store.get_account().balance
                except Exception:
                    eq_usd = None
            if eq_usd is not None and acc_ccy in ("USC", "CENT", "CENTS", "EUC"):
                eq_usd = eq_usd / Decimal("100")
            open_risk = compute_open_portfolio_risk(
                positions,
                equity_usd=eq_usd,
                account_currency=acc_ccy,
                spec_resolver=self._get_supported_spec,
            )
        except Exception:
            open_risk = None

        return {
            "trading_mode": "paper",
            "connected": bool(self.market_data.connected),
            "recovery_complete": self.recovery_complete,
            "recovery_error": recovery_error,
            "selected_symbol": self.selected_symbol,
            "quote_age_seconds": quote_age,
            "bid": _decimal_text(quote.bid) if quote is not None else None,
            "ask": _decimal_text(quote.ask) if quote is not None else None,
            "can_open": can_open,
            "symbol_error": symbol_error,
            "scalp_cycle": None,
            "journal_health": tuning_journal.get_journal_health(),
            "risk_controls": get_risk_controls_manifest(),
            "open_risk": open_risk,
            "account_currency": str(getattr(self, "account_currency", "USD") or "USD").strip().upper(),
        }

    def symbol_status(self) -> list[dict[str, Any]]:
        return [
            {
                **_symbol_data(spec),
                "supported": self._symbol_error(spec) is None,
                "reason": self._symbol_error(spec),
                "selected": spec.symbol.casefold() == self.selected_symbol.casefold(),
                "quote_age_seconds": self.market_data.get_quote_age_seconds(spec.symbol),
            }
            for spec in self._refresh_specs()
        ]

    def history(self, limit: int = 100) -> list[dict[str, Any]]:
        trades = self.store.get_history(limit)
        if not trades:
            return []
        pids = [t.position.position_id for t in trades]
        bulk_fn = getattr(self.store, "get_position_origins_bulk", None)
        origins_map: dict[str, str] | None = None
        if callable(bulk_fn):
            try:
                cand = bulk_fn(pids)
                if isinstance(cand, dict):
                    origins_map = cand
            except Exception:
                origins_map = None
        notes_fn = getattr(self.store, "get_close_notes_bulk", None)
        notes_map: dict[str, dict[str, Any]] = {}
        if callable(notes_fn):
            try:
                cand_notes = notes_fn(pids)
                if isinstance(cand_notes, dict):
                    notes_map = cand_notes
            except Exception:
                notes_map = {}
        rows: list[dict[str, Any]] = []
        for trade in trades:
            item = _trade_data(trade, close_info=notes_map.get(trade.position.position_id))
            if origins_map is not None:
                item["origin"] = origins_map.get(trade.position.position_id)
            else:
                try:
                    item["origin"] = self.store.get_position_origin(trade.position.position_id)
                except Exception:
                    item["origin"] = None
            rows.append(item)
        return rows

    def mark_runtime_error(self, message: str) -> None:
        self.recovery_error = message
        self.recovery_complete = False

    def _require_ready_to_trade(self) -> None:
        if not self.market_data.connected:
            raise TradingUnavailableError("MT5 chưa kết nối.")
        if not self.recovery_complete or self.recovery_error:
            raise TradingUnavailableError(
                self.recovery_error or "Đang phục hồi dữ liệu lịch sử MT5."
            )

    def _normalize_quote_for_spec(self, quote: Quote, symbol: str) -> Quote:
        spec = self._specs.get(symbol) or self._specs.get(symbol.casefold())
        if spec is None:
            try:
                spec = self._get_supported_spec(symbol)
            except Exception:
                spec = None
        if spec is None or spec.tick_size <= Decimal("0") or spec.digits < 0:
            return quote
        snapped_bid = _snap_price(quote.bid, spec)
        snapped_ask = _snap_price(quote.ask, spec)
        if snapped_bid == quote.bid and snapped_ask == quote.ask:
            return quote
        return Quote(
            symbol=quote.symbol,
            time_msc=quote.time_msc,
            bid=snapped_bid,
            ask=snapped_ask,
            cursor=quote.cursor,
        )

    def _fresh_quote(self, symbol: str) -> Quote:
        if not self.market_data.connected:
            raise TradingUnavailableError("MT5 chưa kết nối.")
        quote = self.market_data.get_latest_quote(symbol)
        if quote is None:
            raise TradingUnavailableError(f"Chưa có báo giá mới cho {symbol}.")
        age = self.market_data.get_quote_age_seconds(symbol)
        if age is None or age > MAX_QUOTE_AGE_SECONDS:
            raise TradingUnavailableError(f"Báo giá {symbol} đã cũ; không thể giao dịch.")
        quote = self._normalize_quote_for_spec(quote, symbol)
        self._quotes[symbol] = quote
        self._quotes[symbol.casefold()] = quote
        return quote

    def _quote_for_account(self, symbol: str) -> Quote:
        quote = self.market_data.get_latest_quote(symbol)
        if quote is None:
            quote = self._quotes.get(symbol) or self._quotes.get(symbol.casefold())
        if quote is None:
            raise TradingUnavailableError(f"Chưa có báo giá cho vị thế {symbol}.")
        return quote

    def _currency_to_account(self, currency: str, as_of_msc: int, *, live: bool) -> Decimal:
        rate_usd = self._currency_to_usd(currency, as_of_msc, live=live)
        acc_ccy = str(getattr(self, "account_currency", "USD") or "USD").strip().upper()
        if acc_ccy in ("USC", "CENT", "CENTS", "EUC"):
            return rate_usd * Decimal("100")
        return rate_usd

    def _currency_to_usd(self, currency: str, as_of_msc: int, *, live: bool) -> Decimal:
        normalized = currency.upper()
        if normalized in USD_EQUIVALENT_CURRENCIES:
            return Decimal("1")

        adjacency: dict[str, list[tuple[str, SymbolSpec, bool]]] = {}
        for spec in self._specs.values():
            base = spec.currency_base.upper()
            profit = spec.currency_profit.upper()
            if not base or not profit:
                continue
            adjacency.setdefault(base, []).append((profit, spec, True))
            adjacency.setdefault(profit, []).append((base, spec, False))

        queue = deque([(normalized, Decimal("1"))])
        visited = {normalized}
        while queue:
            current, rate = queue.popleft()
            for next_currency, spec, base_to_profit in adjacency.get(current, []):
                if next_currency in visited:
                    continue
                quote = self._conversion_quote(spec.symbol, as_of_msc, live=live)
                if quote is None:
                    continue
                edge_rate = quote.bid if base_to_profit else Decimal("1") / quote.ask
                converted_rate = rate * edge_rate
                if next_currency == USD_CURRENCY:
                    return converted_rate
                visited.add(next_currency)
                queue.append((next_currency, converted_rate))
        raise TradingUnavailableError(
            f"Không có báo giá quy đổi {normalized} sang USD đủ mới."
        )

    def _conversion_quote(
        self,
        symbol: str,
        as_of_msc: int,
        *,
        live: bool,
    ) -> Quote | None:
        quote = self._quotes.get(symbol) or self._quotes.get(symbol.casefold())
        if live:
            latest = self.market_data.get_latest_quote(symbol)
            if latest is not None:
                quote = latest
                self._quotes[symbol] = latest
                self._quotes[symbol.casefold()] = latest
        if quote is None:
            return None
        if live:
            age = self.market_data.get_quote_age_seconds(symbol)
            if age is None or age > MAX_QUOTE_AGE_SECONDS:
                return None
        elif quote.time_msc > as_of_msc or as_of_msc - quote.time_msc > int(MAX_QUOTE_AGE_SECONDS * 1000):
            return None
        if quote.bid <= 0 or quote.ask <= 0:
            return None
        return quote

    def _refresh_specs(self) -> list[SymbolSpec]:
        specs = self.market_data.get_symbols()
        self._specs = {spec.symbol.casefold(): spec for spec in specs}
        return specs

    def _get_supported_spec(self, symbol: str) -> SymbolSpec:
        spec = self._specs.get(symbol.casefold())
        if spec is None:
            self._refresh_specs()
            spec = self._specs.get(symbol.casefold())
        if spec is None:
            raise PaperTradingError(f"MT5 không hỗ trợ symbol {symbol}.")
        reason = self._symbol_error(spec)
        if reason is not None:
            raise PaperTradingError(reason)
        return spec

    def _symbol_error(self, spec: SymbolSpec) -> str | None:
        if spec.trade_calc_mode not in SUPPORTED_TRADE_CALC_MODES:
            return f"Chế độ tính MT5 {spec.trade_calc_mode} chưa được hỗ trợ."
        if not spec.currency_base or not spec.currency_profit or not spec.currency_margin:
            return "Metadata tiền tệ của symbol chưa đầy đủ."
        if spec.currency_margin not in {spec.currency_base, spec.currency_profit}:
            return f"Đồng tiền ký quỹ {spec.currency_margin} chưa được hỗ trợ."
        for currency in (spec.currency_profit, spec.currency_margin):
            try:
                self._conversion_symbols(currency)
            except PaperTradingError as exc:
                return str(exc)
        return None

    def _conversion_symbols_for_spec(self, spec: SymbolSpec) -> set[str]:
        symbols: set[str] = set()
        for currency in (spec.currency_profit, spec.currency_margin):
            symbols.update(self._conversion_symbols(currency))
        return symbols

    def _conversion_symbols(self, currency: str) -> set[str]:
        start = currency.upper()
        if start in USD_EQUIVALENT_CURRENCIES:
            return set()
        adjacency: dict[str, list[tuple[str, str]]] = {}
        for spec in self._specs.values():
            base = spec.currency_base.upper()
            profit = spec.currency_profit.upper()
            if not base or not profit:
                continue
            adjacency.setdefault(base, []).append((profit, spec.symbol))
            adjacency.setdefault(profit, []).append((base, spec.symbol))

        queue = deque([(start, set())])
        visited = {start}
        while queue:
            current, path = queue.popleft()
            for next_currency, symbol in adjacency.get(current, []):
                if next_currency in visited:
                    continue
                next_path = path | {symbol}
                if next_currency == USD_CURRENCY:
                    return next_path
                visited.add(next_currency)
                queue.append((next_currency, next_path))
        raise PaperTradingError(f"Không có cặp symbol để quy đổi {start} sang USD.")

    def _update_watchlist(self, positions: list[PaperPosition] | None = None) -> None:
        if self.isolated_paper_label:
            return
        open_positions = positions if positions is not None else self.store.get_open_positions()
        symbols = {self.selected_symbol} | set(getattr(self, "_active_symbols", set()))
        configured_symbol = (self.market_data.settings.symbol or "").strip().casefold()
        default_spec = self._specs.get(configured_symbol) if configured_symbol else None
        if default_spec is not None:
            symbols.add(default_spec.symbol)
        symbols.update(
            self._specs[position.symbol.casefold()].symbol
            if position.symbol.casefold() in self._specs
            else position.symbol
            for position in open_positions
        )
        for symbol in tuple(symbols):
            spec = self._specs.get(symbol.casefold())
            if spec is None:
                continue
            try:
                symbols.update(self._conversion_symbols_for_spec(spec))
            except PaperTradingError:
                continue
        self.market_data.set_watchlist(symbols)

    def _resolve_settings(self) -> Settings:
        st = getattr(self.market_data, "settings", None)
        return st if st is not None else get_settings()

    def _notify_position_opened(self, position: PaperPosition, origin: str = "manual") -> None:
        try:
            settings = self._resolve_settings()
            eff_origin = f"paper_{self.isolated_paper_label}" if self.isolated_paper_label else origin
            from .notifier import notify_position_opened
            notify_position_opened(settings, position, eff_origin)
        except Exception as exc:
            logger.warning("Không thể gửi thông báo mở vị thế qua Telegram: %s", exc)

    def _notify_position_closed(
        self,
        trade: PaperTrade,
        *,
        close_note: str | None = None,
        close_source: str | None = None,
    ) -> None:
        if self.isolated_paper_label:
            note_suffix = f" | Lý do: {close_note}" if close_note else ""
            logger.info(
                "🧪 [%s] Đóng vị thế Paper %s %s (%s): Exit=%s, P&L=%s%s",
                self.isolated_paper_label,
                trade.position.side.upper(),
                trade.position.symbol,
                trade.reason,
                trade.exit_price,
                trade.realized_pnl,
                note_suffix,
            )
        try:
            settings = self._resolve_settings()
            from .notifier import notify_position_closed
            extra_kw: dict[str, Any] = {}
            if close_note:
                extra_kw["close_note"] = close_note
            if close_source:
                extra_kw["close_source"] = close_source
            acc_ccy = str(getattr(self, "account_currency", "USD") or "USD").strip().upper()
            if acc_ccy in CENT_ACCOUNT_CURRENCIES:
                extra_kw["pnl_currency"] = acc_ccy
            if self.isolated_paper_label:
                notify_position_closed(
                    settings,
                    trade,
                    origin=f"paper_{self.isolated_paper_label}",
                    **extra_kw,
                )
            else:
                notify_position_closed(
                    settings,
                    trade,
                    **extra_kw,
                )
        except Exception as exc:
            logger.warning("Không thể gửi thông báo đóng vị thế qua Telegram: %s", exc)
        if not self.isolated_paper_label:
            try:
                export_trade_history_md(self.store)
            except Exception as exc:
                logger.debug("Không thể cập nhật trade_history.md: %s", exc)

    def _notify_break_even(
        self,
        position: PaperPosition,
        new_sl: Decimal,
        *,
        reason_note: str | None = None,
        origin: str | None = None,
    ) -> None:
        try:
            settings = self._resolve_settings()
            from .notifier import notify_break_even_triggered
            eff_origin = f"paper_{self.isolated_paper_label}" if self.isolated_paper_label else origin
            if eff_origin and reason_note is not None:
                notify_break_even_triggered(
                    settings, position, new_sl, reason_note=reason_note, origin=eff_origin
                )
            elif eff_origin:
                notify_break_even_triggered(settings, position, new_sl, origin=eff_origin)
            elif reason_note is not None:
                notify_break_even_triggered(settings, position, new_sl, reason_note=reason_note)
            else:
                notify_break_even_triggered(settings, position, new_sl)
        except Exception as exc:
            logger.warning("Không thể gửi thông báo Break-Even qua Telegram: %s", exc)

    @staticmethod
    def _cursor_time_msc(cursor: str) -> int:
        try:
            value = json.loads(cursor)["time_msc"]
            return int(value)
        except (KeyError, TypeError, ValueError):
            raise PaperTradingError("Tick cursor lưu trong DB không hợp lệ.")


router = APIRouter(prefix="/api/paper")


def _service(request: Request) -> PaperTradingService:
    service = getattr(request.app.state, "trading_service", None) or getattr(request.app.state, "paper_service", None)
    if not isinstance(service, PaperTradingService):
        raise HTTPException(status_code=503, detail="Trading service chưa sẵn sàng.")
    return service


def _auto_engine(request: Request, symbol: str | None = None) -> Any:
    engine = getattr(request.app.state, "smc_auto_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="SMC auto engine chưa sẵn sàng.")
    if hasattr(engine, "get_engine"):
        sym = symbol
        if not sym:
            service = getattr(request.app.state, "paper_service", None)
            sym = getattr(service, "selected_symbol", None)
        if sym:
            sub = engine.get_engine(sym)
            if sub is not None:
                return sub
    return engine


def _http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, HTTPException):
        return exc
    if isinstance(exc, (TradingUnavailableError, MarketDataError)):
        return HTTPException(status_code=503, detail=str(exc))
    if isinstance(exc, PositionAlreadyClosedError):
        return HTTPException(status_code=409, detail=str(exc))
    if isinstance(exc, PositionNotFoundError):
        return HTTPException(status_code=404, detail=str(exc))
    if isinstance(exc, PaperTradingError):
        return HTTPException(status_code=400, detail=str(exc))
    logger.exception("Paper trading request failed: %s", exc)
    return HTTPException(status_code=500, detail="Lỗi xử lý paper trading.")


@router.get("/status")
def get_status(request: Request) -> dict[str, Any]:
    return _service(request).status()


@router.get("/symbols")
def get_symbols(request: Request) -> list[dict[str, Any]]:
    try:
        return _service(request).symbol_status()
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/watch")
def watch_symbol(payload: WatchRequest, request: Request) -> dict[str, str]:
    try:
        service = _service(request)
        service.select_symbol(payload.symbol)
        engine = getattr(request.app.state, "smc_auto_engine", None)
        if engine is not None:
            engine.on_symbol_changed(service.selected_symbol)
            engine.schedule_history_warmup(service.selected_symbol)
        return {"selected_symbol": service.selected_symbol}
    except Exception as exc:
        raise _http_error(exc) from exc


@router.get("/auto/status")
def get_auto_status(request: Request, symbol: str | None = None) -> Any:
    try:
        engine = _auto_engine(request, symbol=symbol)
        if hasattr(engine, "status"):
            try:
                return engine.status(symbol=symbol)
            except TypeError:
                return engine.status()
        return engine.status()
    except HTTPException:
        raise
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/auto/control")
def control_auto(payload: AutoControlRequest, request: Request) -> Any:
    try:
        engine = _auto_engine(request, symbol=payload.symbol)
        if payload.action == "enable":
            status = engine.set_enabled(True)
        elif payload.action == "disable":
            status = engine.set_enabled(False)
        elif payload.action == "pause":
            status = engine.pause()
        else:
            status = engine.resume()
        return status
    except HTTPException:
        raise
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("SMC auto control failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/auto/strategy")
def set_auto_strategy(payload: AutoStrategyRequest, request: Request) -> Any:
    try:
        engine = _auto_engine(request, symbol=payload.symbol)
        return engine.set_strategy_mode(payload.strategy_mode)
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("SMC auto strategy selection failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


def _sync_exp_runner_for_core_slot(
    request: Request,
    symbol: str | None,
    slot: int,
    updates: dict[str, Any],
) -> None:
    if not updates:
        return
    exp_mgr = getattr(request.app.state, "experimental_flows", None)
    if exp_mgr is None or not hasattr(exp_mgr, "update_flow_config"):
        return
    try:
        from .flow_storage_identity import core_slot_flow_id

        eff_sym = symbol
        if not eff_sym:
            svc = getattr(request.app.state, "paper_service", None)
            eff_sym = getattr(svc, "selected_symbol", None)
        fid = core_slot_flow_id(str(eff_sym or ""), slot)
        if not fid:
            return
        runners = getattr(exp_mgr, "runners", None)
        if isinstance(runners, dict) and fid not in runners:
            return
        exp_mgr.update_flow_config(fid, **updates)
    except Exception:
        pass


@router.post("/auto/timeframes")
def set_auto_timeframe_preset(payload: AutoTimeframeRequest, request: Request) -> Any:
    try:
        logger.info(
            "API /auto/timeframes: symbol=%s, trigger=%s, setup=%s, macro=%s, preset=%s, disp=%s, buffer_atr_mult=%s, swing_left=%s, max_pen=%s, min_wick=%s, eqh_tol=%s",
            payload.symbol, payload.trigger_tf, payload.setup_tf, payload.macro_tf, payload.timeframe_preset, payload.displacement_mult,
            payload.buffer_atr_mult, payload.swing_left, payload.max_penetration_atr, payload.min_wick_body_ratio, payload.eqh_tolerance_atr,
        )
        engine = _auto_engine(request, symbol=payload.symbol)
        exp_updates: dict[str, Any] = {}
        for src_k, dst_k in (
            ("trigger_tf", "trigger_tf"),
            ("setup_tf", "setup_tf"),
            ("macro_tf", "macro_tf"),
            ("displacement_mult", "displacement_mult"),
            ("buffer_atr_mult", "buffer_atr_mult"),
            ("swing_left", "swing_left"),
            ("max_penetration_atr", "max_penetration_atr"),
            ("min_wick_body_ratio", "min_wick_body_ratio"),
            ("eqh_tolerance_atr", "eqh_tolerance_atr"),
            ("primary_rr", "primary_rr"),
            ("max_chase_atr", "max_chase_atr"),
            ("max_mss_body_atr", "max_mss_body_atr"),
            ("l1_sl_min_dist", "sl_min_dist"),
            ("l1_sl_max_dist", "sl_max_dist"),
            ("l1_tp_floor", "tp_floor"),
            ("l1_tp_ceiling", "tp_ceiling"),
            ("l1_max_sl_atr", "max_sl_atr"),
            ("l1_max_sl_chase_atr", "max_sl_chase_atr"),
            ("l1_ob_only", "ob_only"),
            ("l1_align_setup", "align_setup_bias"),
            ("l1_london_ny_only", "london_ny_only"),
        ):
            val = getattr(payload, src_k, None)
            if val is not None:
                exp_updates[dst_k] = val
        for clr_src, clr_dst in (
            ("clear_l1_sl_min_dist", "clear_sl_min_dist"),
            ("clear_l1_sl_max_dist", "clear_sl_max_dist"),
            ("clear_l1_tp_floor", "clear_tp_floor"),
            ("clear_l1_tp_ceiling", "clear_tp_ceiling"),
            ("clear_l1_max_sl_atr", "clear_max_sl_atr"),
            ("clear_l1_max_sl_chase_atr", "clear_max_sl_chase_atr"),
        ):
            if bool(getattr(payload, clr_src, False)):
                exp_updates[clr_dst] = True
        if payload.trigger_tf and payload.setup_tf and payload.macro_tf:
            res = engine.set_custom_timeframes(
                trigger_tf=payload.trigger_tf,
                setup_tf=payload.setup_tf,
                macro_tf=payload.macro_tf,
                preset=payload.timeframe_preset,
                displacement_mult=payload.displacement_mult,
                buffer_atr_mult=payload.buffer_atr_mult,
                swing_left=payload.swing_left,
                max_penetration_atr=payload.max_penetration_atr,
                min_wick_body_ratio=payload.min_wick_body_ratio,
                eqh_tolerance_atr=payload.eqh_tolerance_atr,
                primary_rr=payload.primary_rr,
                clear_primary_rr=payload.clear_primary_rr,
                max_chase_atr=payload.max_chase_atr,
                clear_max_chase_atr=payload.clear_max_chase_atr,
                max_mss_body_atr=payload.max_mss_body_atr,
                clear_max_mss_body_atr=payload.clear_max_mss_body_atr,
                l1_sl_min_dist=payload.l1_sl_min_dist,
                clear_l1_sl_min_dist=payload.clear_l1_sl_min_dist,
                l1_sl_max_dist=payload.l1_sl_max_dist,
                clear_l1_sl_max_dist=payload.clear_l1_sl_max_dist,
                l1_tp_floor=payload.l1_tp_floor,
                clear_l1_tp_floor=payload.clear_l1_tp_floor,
                l1_tp_ceiling=payload.l1_tp_ceiling,
                clear_l1_tp_ceiling=payload.clear_l1_tp_ceiling,
                l1_max_sl_atr=payload.l1_max_sl_atr,
                clear_l1_max_sl_atr=payload.clear_l1_max_sl_atr,
                l1_max_sl_chase_atr=payload.l1_max_sl_chase_atr,
                clear_l1_max_sl_chase_atr=payload.clear_l1_max_sl_chase_atr,
                l1_ob_only=payload.l1_ob_only,
                clear_l1_ob_only=payload.clear_l1_ob_only,
                l1_align_setup=payload.l1_align_setup,
                clear_l1_align_setup=payload.clear_l1_align_setup,
                l1_london_ny_only=payload.l1_london_ny_only,
                clear_l1_london_ny_only=payload.clear_l1_london_ny_only,
            )
            _sync_exp_runner_for_core_slot(request, payload.symbol, 1, exp_updates)
            return res
        if payload.displacement_mult is not None and hasattr(engine, "set_displacement_mult"):
            res = engine.set_displacement_mult(payload.displacement_mult)
            _sync_exp_runner_for_core_slot(request, payload.symbol, 1, exp_updates)
            return res
        if payload.buffer_atr_mult is not None and hasattr(engine, "set_buffer_atr_mult"):
            res = engine.set_buffer_atr_mult(payload.buffer_atr_mult)
            _sync_exp_runner_for_core_slot(request, payload.symbol, 1, exp_updates)
            return res
        if payload.swing_left is not None and hasattr(engine, "set_swing_left"):
            res = engine.set_swing_left(payload.swing_left)
            _sync_exp_runner_for_core_slot(request, payload.symbol, 1, exp_updates)
            return res
        if payload.timeframe_preset:
            return engine.set_timeframe_preset(payload.timeframe_preset)
        raise ValueError("Yêu cầu cung cấp timeframe_preset hoặc đầy đủ bộ 3 (trigger_tf, setup_tf, macro_tf).")
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("SMC auto timeframe selection failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/auto/l1-config")
def set_auto_l1_config(payload: AutoL1ConfigRequest, request: Request) -> Any:
    try:
        engine = _auto_engine(request, symbol=payload.symbol)
        res = engine.set_l1_config(
            enabled=payload.enabled,
            paused=payload.paused,
            l1_live_mode=payload.l1_live_mode,
            execution_mode=payload.execution_mode,
        )
        l1_exp: dict[str, Any] = {}
        if payload.enabled is not None:
            l1_exp["enabled"] = payload.enabled
        if payload.l1_live_mode is not None:
            l1_exp["live_mode"] = payload.l1_live_mode
        if payload.execution_mode is not None:
            l1_exp["execution_mode"] = payload.execution_mode
        _sync_exp_runner_for_core_slot(request, payload.symbol, 1, l1_exp)
        return res
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("SMC auto L1 config update failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/auto/l2-config")
def set_auto_l2_config(payload: AutoL2ConfigRequest, request: Request) -> Any:
    try:
        engine = _auto_engine(request, symbol=payload.symbol)
        res = engine.set_l2_config(
            l2_enabled=payload.l2_enabled,
            l2_timeframe_preset=payload.l2_timeframe_preset,
            l2_trigger_tf=payload.l2_trigger_tf,
            l2_setup_tf=payload.l2_setup_tf,
            l2_macro_tf=payload.l2_macro_tf,
            l2_buffer_atr_mult=payload.l2_buffer_atr_mult,
            l2_swing_left=payload.l2_swing_left,
            max_penetration_atr=payload.max_penetration_atr,
            min_wick_body_ratio=payload.min_wick_body_ratio,
            eqh_tolerance_atr=payload.eqh_tolerance_atr,
            l2_min_penetration_atr=payload.l2_min_penetration_atr,
            l2_primary_rr=payload.l2_primary_rr,
            l2_min_opposing_rr=payload.l2_min_opposing_rr,
            l2_max_opposing_rr=payload.l2_max_opposing_rr,
            l2_min_pool_score=payload.l2_min_pool_score,
            clear_l2_min_pool_score=payload.clear_l2_min_pool_score,
            l2_allow_counter_setup=payload.l2_allow_counter_setup,
            clear_l2_allow_counter_setup=payload.clear_l2_allow_counter_setup,
            l2_sl_min_dist=payload.l2_sl_min_dist,
            clear_l2_sl_min_dist=payload.clear_l2_sl_min_dist,
            l2_sl_max_dist=payload.l2_sl_max_dist,
            clear_l2_sl_max_dist=payload.clear_l2_sl_max_dist,
            l2_tp_floor=payload.l2_tp_floor,
            clear_l2_tp_floor=payload.clear_l2_tp_floor,
            l2_tp_ceiling=payload.l2_tp_ceiling,
            clear_l2_tp_ceiling=payload.clear_l2_tp_ceiling,
            l2_max_sl_atr=payload.l2_max_sl_atr,
            clear_l2_max_sl_atr=payload.clear_l2_max_sl_atr,
            l2_max_sl_chase_atr=payload.l2_max_sl_chase_atr,
            clear_l2_max_sl_chase_atr=payload.clear_l2_max_sl_chase_atr,
            l2_exclude_htf_swing=payload.l2_exclude_htf_swing,
            clear_l2_exclude_htf_swing=payload.clear_l2_exclude_htf_swing,
            l2_live_mode=payload.l2_live_mode,
            execution_mode=payload.execution_mode,
        )
        l2_exp: dict[str, Any] = {}
        for src_k, dst_k in (
            ("l2_enabled", "enabled"),
            ("l2_live_mode", "live_mode"),
            ("execution_mode", "execution_mode"),
            ("l2_trigger_tf", "trigger_tf"),
            ("l2_setup_tf", "setup_tf"),
            ("l2_macro_tf", "macro_tf"),
            ("l2_buffer_atr_mult", "buffer_atr_mult"),
            ("l2_swing_left", "swing_left"),
            ("max_penetration_atr", "max_penetration_atr"),
            ("min_wick_body_ratio", "min_wick_body_ratio"),
            ("eqh_tolerance_atr", "eqh_tolerance_atr"),
            ("l2_min_penetration_atr", "min_penetration_atr"),
            ("l2_primary_rr", "primary_rr"),
            ("l2_min_opposing_rr", "min_opposing_rr"),
            ("l2_max_opposing_rr", "max_opposing_rr"),
            ("l2_min_pool_score", "min_pool_score"),
            ("l2_allow_counter_setup", "allow_counter_setup"),
            ("l2_sl_min_dist", "sl_min_dist"),
            ("l2_sl_max_dist", "sl_max_dist"),
            ("l2_tp_floor", "tp_floor"),
            ("l2_tp_ceiling", "tp_ceiling"),
            ("l2_max_sl_atr", "max_sl_atr"),
            ("l2_max_sl_chase_atr", "max_sl_chase_atr"),
            ("l2_exclude_htf_swing", "exclude_htf_swing"),
        ):
            val = getattr(payload, src_k, None)
            if val is not None:
                l2_exp[dst_k] = val
        for clr_src, clr_dst in (
            ("clear_l2_sl_min_dist", "clear_sl_min_dist"),
            ("clear_l2_sl_max_dist", "clear_sl_max_dist"),
            ("clear_l2_tp_floor", "clear_tp_floor"),
            ("clear_l2_tp_ceiling", "clear_tp_ceiling"),
            ("clear_l2_max_sl_atr", "clear_max_sl_atr"),
            ("clear_l2_max_sl_chase_atr", "clear_max_sl_chase_atr"),
        ):
            if bool(getattr(payload, clr_src, False)):
                l2_exp[clr_dst] = True
        _sync_exp_runner_for_core_slot(request, payload.symbol, 2, l2_exp)
        return res
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("SMC auto L2 config update failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


class ExperimentalFlowConfigRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool | None = None
    execution_mode: str | None = None
    live_mode: bool | None = None
    symbol: str | None = None
    trigger_tf: str | None = None
    setup_tf: str | None = None
    macro_tf: str | None = None
    displacement_mult: float | None = None
    buffer_atr_mult: float | None = None
    swing_left: int | None = None
    primary_rr: float | None = None
    max_chase_atr: float | None = None
    max_mss_body_atr: float | None = None
    zone_ttl_bars: int | None = None
    retest_window_bars: int | None = None
    min_penetration_atr: float | None = None
    max_penetration_atr: float | None = None
    min_wick_body_ratio: float | None = None
    min_body_ratio: float | None = None
    retest_tol_atr: float | None = None
    eqh_tolerance_atr: float | None = None
    allow_counter_setup: bool | None = None
    min_pool_score: float | None = None
    exclude_htf_swing: bool | None = None
    breakout_lookback: int | None = None
    max_box_width_atr: float | None = None
    clear_max_box_width_atr: bool = False
    macro_swing_left: int | None = None
    min_stretch_atr: float | None = None
    max_macro_e21_overshoot_atr: float | None = None
    clear_max_macro_e21_overshoot_atr: bool = False
    max_macro_e21_counter_atr: float | None = None
    clear_max_macro_e21_counter_atr: bool = False
    counter_htf_min_macro_stretch_atr: float | None = None
    clear_counter_htf_min_macro_stretch_atr: bool = False
    max_setup_e21_stretch_atr: float | None = None
    clear_max_setup_e21_stretch_atr: bool = False
    min_setup_e21_stretch_atr: float | None = None
    failed_pool_cooldown_hours: float | None = None
    min_opposing_htf_ob_room_r: float | None = None
    clear_min_opposing_htf_ob_room_r: bool = False
    htf_bias_tf: str | None = None
    clear_htf_bias_tf: bool = False
    clear_macro_swing_left: bool = False
    rsi_period: int | None = None
    div_lookback_bars: int | None = None
    min_rsi_diff: float | None = None
    rsi_extreme_low: float | None = None
    rsi_extreme_high: float | None = None
    min_rsi_mid_cool: float | None = None
    allow_double_sweep: bool | None = None
    max_macro_adx: float | None = None
    clear_max_macro_adx: bool = False
    max_setup_adx: float | None = None
    clear_max_setup_adx: bool = False
    bb_period: int | None = None
    bb_std: float | None = None
    d1_trend_align_adx: float | None = None
    clear_d1_trend_align_adx: bool = False
    london_ny_only: bool | None = None
    asia_weekend_only: bool | None = None
    require_sweep_confirm: bool | None = None
    sweep_lookback_bars: int | None = None
    same_side_sl_cooldown_hours: float | None = None
    session_start_utc: int | None = None
    clear_session_start_utc: bool = False
    session_end_utc: int | None = None
    clear_session_end_utc: bool = False
    late_session_start_utc: int | None = None
    clear_late_session_start_utc: bool = False
    late_session_max_setup_e21_stretch_atr: float | None = None
    clear_late_session_max_setup_e21_stretch_atr: bool = False
    align_setup_bias: bool | None = None
    buffer_cap_atr: float | None = None
    clear_buffer_cap_atr: bool = False
    sl_min_dist: float | None = None
    clear_sl_min_dist: bool = False
    sl_max_dist: float | None = None
    clear_sl_max_dist: bool = False
    max_sl_atr: float | None = None
    clear_max_sl_atr: bool = False
    max_sl_chase_atr: float | None = None
    clear_max_sl_chase_atr: bool = False
    tp_floor: float | None = None
    clear_tp_floor: bool = False
    tp_ceiling: float | None = None
    clear_tp_ceiling: bool = False
    ob_only: bool | None = None
    composite_poi: bool | None = None
    enable_fvg_inducement_shield: bool | None = None
    weekend_require_mss: bool | None = None
    trigger_invalidation: bool | None = None
    min_opposing_rr: float | None = None
    clear_min_opposing_rr: bool = False
    max_opposing_rr: float | None = None
    clear_max_opposing_rr: bool = False
    tp_mode: str | None = None
    min_effective_rr: float | None = None
    max_dol_rr_cap: float | None = None
    outward_extra_rr: float | None = None
    dol_front_run_atr: float | None = None
    wall_front_pad_atr: float | None = None
    inward_min_score: float | None = None
    outward_min_score: float | None = None
    hard_wall_min_rr: float | None = None
    block_on_4h_ob_wall: bool | None = None


@router.get("/experimental-flows")
def get_experimental_flows(request: Request) -> dict[str, Any]:
    mgr = getattr(request.app.state, "experimental_flows", None)
    if mgr is None:
        return {"flows": [], "generated_at": datetime.now(timezone.utc).isoformat()}
    return mgr.status_all()


@router.post("/experimental-flows/{flow_id}/config")
def update_experimental_flow_config(
    flow_id: str,
    payload: ExperimentalFlowConfigRequest,
    request: Request,
) -> dict[str, Any]:
    mgr = getattr(request.app.state, "experimental_flows", None)
    if mgr is None:
        raise HTTPException(status_code=503, detail="ExperimentalFlowManager is not initialized.")
    try:
        return mgr.update_flow_config(flow_id, **payload.model_dump(exclude_none=True))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


def _extract_optional_close_body(body: Any) -> tuple[str | None, dict[str, Any] | None]:
    if not isinstance(body, dict):
        return None, None
    note = str(body.get("close_note") or body.get("reason") or "").strip() or None
    src = str(body.get("close_source") or "").strip() or None
    code = str(body.get("close_reason_code") or "").strip() or None
    if note is None and src is None and code is None:
        return None, None
    meta: dict[str, Any] = {"close_source": src or "manual"}
    if note:
        meta["close_note"] = note
    if code:
        meta["close_reason_code"] = code
    return note, meta


async def _read_optional_close_body(request: Request) -> Any:
    raw_bytes = await request.body()
    if not raw_bytes or not raw_bytes.strip():
        return None
    try:
        body = json.loads(raw_bytes)
    except (json.JSONDecodeError, UnicodeDecodeError):
        logger.warning(
            "Malformed close metadata JSON; proceeding with the close without metadata."
        )
        return None
    if not isinstance(body, dict):
        logger.warning(
            "Invalid close metadata body shape; proceeding with the close without metadata."
        )
        return None
    return body


@router.post("/experimental-flows/{flow_id}/positions/{position_id}/close")
async def close_experimental_flow_position(
    flow_id: str,
    position_id: str,
    request: Request,
) -> dict[str, Any]:
    mgr = getattr(request.app.state, "experimental_flows", None)
    if mgr is None:
        raise HTTPException(status_code=503, detail="ExperimentalFlowManager is not initialized.")
    body = await _read_optional_close_body(request)
    close_note, close_meta = _extract_optional_close_body(body)
    try:
        if close_note is not None or close_meta is not None:
            trade = mgr.close_position(
                flow_id,
                position_id,
                close_note=close_note,
                close_meta=close_meta,
            )
        else:
            trade = mgr.close_position(flow_id, position_id)
        return _trade_data(trade, close_info=close_meta)
    except PermissionError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except (ValueError, LookupError) as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/experimental-flows/{flow_id}/trigger-boss")
def trigger_experimental_flow_boss(
    flow_id: str,
    request: Request,
) -> dict[str, Any]:
    mgr = getattr(request.app.state, "experimental_flows", None)
    if mgr is None:
        raise HTTPException(status_code=503, detail="ExperimentalFlowManager is not initialized.")
    auto_mgr = getattr(request.app.state, "smc_auto_engine", None) or getattr(
        request.app.state, "auto_manager", None
    )
    try:
        return mgr.trigger_boss_manual(flow_id, auto_manager=auto_mgr)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except OverflowError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/auto/bypass-daily-loss")
def set_bypass_daily_loss_endpoint(payload: BypassDailyLossRequest, request: Request) -> Any:
    try:
        service = _service(request)
        service.set_bypass_daily_loss(payload.bypass, reset_capital=payload.reset_capital)
        engine = _auto_engine(request, symbol=payload.symbol)
        if engine is not None and hasattr(engine, "set_bypass_daily_loss"):
            return engine.set_bypass_daily_loss(payload.bypass, reset_capital=payload.reset_capital)
        return {"status": "ok", "bypass_daily_loss": payload.bypass}
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("Bypass daily loss failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/auto/sync-ohlcv")
def sync_all_ohlcv_endpoint(request: Request) -> Any:
    try:
        service = _service(request)
        symbol = service.selected_symbol
        results = service.market_data.sync_all_ohlcv(symbol)
        return {
            "symbol": symbol,
            "synced_timeframes": results,
            "total_synced": sum(1 for count in results.values() if count > 0),
            "total_timeframes": len(results),
        }
    except Exception as exc:
        logger.exception("Đồng bộ toàn bộ OHLCV thất bại: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/preview")
def preview_position(payload: OpenPositionRequest, request: Request) -> dict[str, Any]:
    try:
        preview = _service(request).preview_order(
            payload.symbol,
            payload.side,
            payload.volume,
            payload.stop_loss,
            payload.take_profit,
        )
        return {
            "symbol": preview.symbol,
            "side": preview.side,
            "volume": _decimal_text(preview.volume),
            "entry_price": _decimal_text(preview.entry_price),
            "stop_loss": _decimal_text(preview.stop_loss) if preview.stop_loss is not None else None,
            "take_profit": _decimal_text(preview.take_profit) if preview.take_profit is not None else None,
            "margin_required": _decimal_text(preview.margin_required),
            "margin_available": _decimal_text(preview.margin_available),
        }
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/positions", status_code=201)
def create_position(payload: OpenPositionRequest, request: Request) -> dict[str, Any]:
    try:
        position = _service(request).open_position(
            payload.symbol,
            payload.side,
            payload.volume,
            payload.stop_loss,
            payload.take_profit,
        )
        return _position_data(position)
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/positions/{position_id}/close")
async def close_position(position_id: str, request: Request) -> dict[str, Any]:
    body = await _read_optional_close_body(request)
    close_note, close_meta = _extract_optional_close_body(body)
    try:
        svc = _service(request)
        if close_note is not None or close_meta is not None:
            trade = svc.close_position(position_id, close_note=close_note, close_meta=close_meta)
        else:
            trade = svc.close_position(position_id)
        return _trade_data(trade, close_info=close_meta)
    except Exception as exc:
        raise _http_error(exc) from exc


@router.get("/account")
def get_account(request: Request) -> dict[str, str]:
    try:
        return _account_data(_service(request).account_summary())
    except Exception as exc:
        raise _http_error(exc) from exc


@router.get("/positions")
def get_positions(request: Request) -> list[dict[str, Any]]:
    try:
        return _service(request).open_positions()
    except Exception as exc:
        raise _http_error(exc) from exc


@router.get("/orders")
def get_pending_orders(request: Request) -> list[dict[str, Any]]:
    try:
        return _service(request).pending_orders()
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/orders/{order_id}/cancel")
def cancel_pending_order(order_id: str, request: Request) -> dict[str, Any]:
    try:
        return _service(request).cancel_pending_order(order_id)
    except Exception as exc:
        raise _http_error(exc) from exc


DEFAULT_REPORTS_DIR = Path(__file__).resolve().parent.parent / "reports"


def export_trade_history_md(store: PaperStore, reports_dir: Any = None) -> Any:
    target_dir = Path(reports_dir) if reports_dir is not None else DEFAULT_REPORTS_DIR
    target_dir.mkdir(parents=True, exist_ok=True)
    file_path = target_dir / "trade_history.md"

    trades = store.get_history(limit=500)

    total_trades = len(trades)
    win_count = sum(1 for t in trades if t.realized_pnl > Decimal("0"))
    loss_count = sum(1 for t in trades if t.realized_pnl < Decimal("0"))
    breakeven_count = sum(1 for t in trades if t.realized_pnl == Decimal("0"))
    total_pnl = sum((t.realized_pnl for t in trades), Decimal("0"))
    winrate = round((win_count / (win_count + loss_count) * 100), 1) if (win_count + loss_count) > 0 else 0.0

    lines = [
        "# 📊 NHẬT KÝ LỊCH SỬ GIAO DỊCH (TRADE HISTORY)",
        f"> Cập nhật tự động lúc: **{datetime.now(HCM).strftime('%Y-%m-%d %H:%M:%S')} (Giờ VN)**",
        "",
        "## 📈 Tổng quan hiệu suất",
        f"- **Tổng số lệnh đã đóng:** {total_trades}",
        f"- **Kết quả:** {win_count} Thắng (TP) | {loss_count} Thua (SL) | {breakeven_count} Hòa vốn",
        f"- **Tỷ lệ thắng (Winrate):** {winrate}%",
        f"- **Tổng P&L đã chốt:** {total_pnl:+.2f} USD",
        "",
        "## 📝 Danh sách chi tiết các lệnh",
        "| # | Thời gian đóng (VN) | Symbol | Chiều | Lot | Giá vào | Giá thoát | SL | TP | Lý do | P&L (USD) |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]

    reasons = {
        "take_profit": "Take Profit ✅",
        "trailing_profit": "Trailing SL 🛡️",
        "break_even": "Hòa vốn (BE) ⚖️",
        "stop_loss": "Stop Loss ❌",
        "manual": "Thủ công ✋",
        "protective_exit": "Thoát bảo vệ 🛡️",
    }

    if trades:
        from .smc_risk import classify_close_outcome

        notes_map: dict[str, dict[str, Any]] = {}
        notes_fn = getattr(store, "get_close_notes_bulk", None)
        if callable(notes_fn):
            try:
                cand_notes = notes_fn([t.position.position_id for t in trades])
                if isinstance(cand_notes, dict):
                    notes_map = cand_notes
            except Exception:
                notes_map = {}

        for idx, t in enumerate(trades, 1):
            closed_dt = datetime.fromtimestamp(t.closed_at_msc / 1000, tz=timezone.utc).astimezone(HCM)
            closed_str = closed_dt.strftime("%Y-%m-%d %H:%M:%S")
            side_str = "BUY" if t.position.side == "buy" else "SELL"
            c_info = notes_map.get(str(t.position.position_id)) or {}
            c_note = str(c_info.get("close_note") or "").replace("|", "/").replace("\n", " ").strip()
            outcome = classify_close_outcome(
                t.reason,
                t.realized_pnl,
                side=t.position.side,
                entry_price=t.position.entry_price,
                stop_loss=t.position.stop_loss,
                symbol=t.position.symbol,
                exit_price=t.exit_price,
                close_note=c_note,
            )
            c_src = str(c_info.get("close_source") or "").strip().lower()
            if c_src == "agy_ai" and c_note:
                reason_str = f"🤖 AGY: {c_note}"
            elif c_note:
                reason_str = f"{reasons.get(outcome, reasons.get(t.reason, t.reason))} ({c_note})"
            else:
                reason_str = reasons.get(outcome, reasons.get(t.reason, t.reason))
            pnl_val = float(t.realized_pnl)
            pnl_str = f"**{pnl_val:+.2f}**" if pnl_val >= 0 else f"{pnl_val:+.2f}"
            sl_str = str(t.position.stop_loss) if t.position.stop_loss else "-"
            tp_str = str(t.position.take_profit) if t.position.take_profit else "-"

            lines.append(
                f"| {idx} | {closed_str} | {t.position.symbol} | {side_str} | {t.position.volume} | "
                f"{t.position.entry_price} | {t.exit_price} | {sl_str} | {tp_str} | {reason_str} | {pnl_str} |"
            )
    else:
        lines.append("| - | Chưa có lệnh nào được đóng | - | - | - | - | - | - | - | - | - |")

    lines.append("")
    content = "\n".join(lines)
    if not file_path.exists() or file_path.read_text(encoding="utf-8", errors="ignore") != content:
        _atomic_write_text(file_path, content)

    today_str = datetime.now(HCM).strftime("%Y-%m-%d")
    daily_file = target_dir / f"trade_history_{today_str}.md"
    if not daily_file.exists() or daily_file.read_text(encoding="utf-8", errors="ignore") != content:
        _atomic_write_text(daily_file, content)

    return file_path


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.parent / f".{target.name}.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
    try:
        tmp_path.write_text(content, encoding="utf-8")
        last_err: OSError | None = None
        for attempt in range(6):
            try:
                os.replace(tmp_path, target)
                last_err = None
                break
            except PermissionError as exc:
                last_err = exc
                time.sleep(0.015 * (attempt + 1))
        if last_err is not None:
            raise last_err
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


_LAST_EXPORTED_HISTORY_SIG: dict[str, tuple[int, str, int, str]] = {}


@router.get("/history")
def get_history(request: Request, limit: int = 100) -> list[dict[str, Any]]:
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 5000:
        raise HTTPException(status_code=400, detail="Tham số limit phải là số nguyên từ 1 đến 5000.")
    try:
        svc = _service(request)
        trades = svc.history(limit)
        try:
            today_key = datetime.now(HCM).strftime("%Y-%m-%d")
            top = trades[0] if trades else {}
            sig = (
                len(trades),
                str(top.get("position_id", "")),
                int(top.get("closed_at_msc", 0) or 0),
                today_key,
            )
            store_key = str(getattr(svc.store, "db_path", "default"))
            if _LAST_EXPORTED_HISTORY_SIG.get(store_key) != sig:
                export_trade_history_md(svc.store)
                _LAST_EXPORTED_HISTORY_SIG[store_key] = sig
        except Exception as exc:
            logger.debug("Lỗi cập nhật trade_history.md: %s", exc)
        return trades
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/history/export")
def export_history_endpoint(request: Request) -> dict[str, Any]:
    try:
        path = export_trade_history_md(_service(request).store)
        return {"ok": True, "file_path": str(path)}
    except Exception as exc:
        raise _http_error(exc) from exc


def _snap_price(price: Decimal, spec: SymbolSpec) -> Decimal:
    if not isinstance(price, Decimal) or not price.is_finite():
        raise PaperTradingError("Price must be a finite decimal value.")
    ticks = (price / spec.tick_size).to_integral_value()
    snapped = ticks * spec.tick_size
    quantum = Decimal(1).scaleb(-spec.digits)
    return snapped.quantize(quantum)


def _default_manual_sl_tp(
    side: Side,
    executable_price: Decimal,
    spec: SymbolSpec,
) -> tuple[Decimal, Decimal]:
    rprof = get_risk_profile(spec.symbol)
    min_tick_gap = spec.tick_size * Decimal("10")
    prof_min = Decimal(str(rprof.min_dist))
    prof_max = Decimal(str(rprof.max_dist))
    prof_tp_floor = Decimal(str(rprof.tp_floor))
    sl_dist = max(prof_min, min(prof_max, prof_min * Decimal("2")), min_tick_gap)
    if executable_price > Decimal("0") and sl_dist >= executable_price:
        sl_dist = max(spec.tick_size * Decimal("2"), executable_price * Decimal("0.01"))
    tp_dist = max(prof_tp_floor, sl_dist * Decimal("1.5"), min_tick_gap)
    if side == "sell" and executable_price > Decimal("0") and tp_dist >= executable_price:
        tp_dist = max(spec.tick_size * Decimal("2"), executable_price * Decimal("0.015"))
    if side == "buy":
        sl = _snap_price(executable_price - sl_dist, spec)
        tp = _snap_price(executable_price + tp_dist, spec)
    else:
        sl = _snap_price(executable_price + sl_dist, spec)
        tp = _snap_price(executable_price - tp_dist, spec)
    return sl, tp


def _decimal_text(value: Decimal) -> str:
    return format(value, "f")


def _position_data(position: PaperPosition) -> dict[str, Any]:
    return {
        "position_id": position.position_id,
        "symbol": position.symbol,
        "side": position.side,
        "volume": _decimal_text(position.volume),
        "entry_price": _decimal_text(position.entry_price),
        "stop_loss": _decimal_text(position.stop_loss),
        "take_profit": _decimal_text(position.take_profit),
        "opened_at_msc": position.opened_at_msc,
        "margin_used": _decimal_text(position.margin_used),
    }


def _trade_data(trade: PaperTrade, close_info: dict[str, Any] | None = None) -> dict[str, Any]:
    from .smc_risk import classify_close_outcome

    info = close_info if isinstance(close_info, dict) else {}
    c_note = str(info.get("close_note") or "").strip() or None
    c_src = str(info.get("close_source") or "").strip() or None
    c_code = str(info.get("close_reason_code") or "").strip() or None
    raw_score = info.get("ai_score")
    c_score: float | None = None
    if not isinstance(raw_score, bool) and raw_score is not None:
        try:
            f_sc = float(raw_score)
            if math.isfinite(f_sc):
                c_score = f_sc
        except (TypeError, ValueError):
            c_score = None
    outcome = classify_close_outcome(
        trade.reason,
        trade.realized_pnl,
        side=trade.position.side,
        entry_price=trade.position.entry_price,
        stop_loss=trade.position.stop_loss,
        symbol=trade.position.symbol,
        exit_price=trade.exit_price,
        close_note=c_note,
    )
    return {
        **_position_data(trade.position),
        "exit_price": _decimal_text(trade.exit_price),
        "closed_at_msc": trade.closed_at_msc,
        "reason": trade.reason,
        "outcome": outcome,
        "realized_pnl": _decimal_text(trade.realized_pnl),
        "close_note": c_note,
        "close_source": c_src,
        "close_reason_code": c_code,
        "ai_close_score": c_score,
    }


def _account_data(summary: PaperAccountSummary) -> dict[str, str]:
    return {
        "balance": _decimal_text(summary.balance),
        "equity": _decimal_text(summary.equity),
        "margin_used": _decimal_text(summary.margin_used),
        "margin_available": _decimal_text(summary.margin_available),
        "leverage": _decimal_text(summary.leverage),
    }


def _symbol_data(spec: SymbolSpec) -> dict[str, Any]:
    return {
        "symbol": spec.symbol,
        "digits": spec.digits,
        "tick_size": _decimal_text(spec.tick_size),
        "volume_min": _decimal_text(spec.volume_min),
        "volume_max": _decimal_text(spec.volume_max),
        "volume_step": _decimal_text(spec.volume_step),
        "contract_size": _decimal_text(spec.contract_size),
        "currency_base": spec.currency_base,
        "currency_profit": spec.currency_profit,
        "currency_margin": spec.currency_margin,
        "trade_calc_mode": spec.trade_calc_mode,
    }
