from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import logging
import math
from pathlib import Path
import time
from typing import Any

import pandas as pd

try:
    import MetaTrader5 as mt5
except Exception:
    mt5 = None

from . import liquidity_context
from .config import Settings
from .configs import (
    CENT_ACCOUNT_CURRENCIES,
    FLOW_DAILY_STOP_R as _CFG_FLOW_DAILY_STOP_R,
    MAX_QUOTE_AGE_SECONDS,
    TRADE_RISK_FRACTION,
    is_crypto_24_7,
    normalize_closed_trade_pnl,
)
from .effective_config import resolve_effective_config_snapshot
from .indicators import atr
from .ingestion import MT5_IPC_LOCK
from .market_data import MT5MarketDataService
from .notifier import (
    notify_auto_sltp_attached,
    notify_break_even_triggered,
    notify_defensive_profit_lock,
    notify_position_closed,
    notify_position_opened,
    notify_sltp_modified,
    notify_tp_extended,
)
from .ohlcv_store import ParquetOHLCVStore
from .paper_api import (
    PaperTradingService,
    PositionNotFoundError,
    TradingUnavailableError,
    export_trade_history_md,
)
from .paper_store import PaperStore
from .paper_trading import (
    PaperAccountSummary,
    PaperPosition,
    PaperTrade,
    PaperTradingError,
    Quote,
    Side,
    SymbolSpec,
)
from .lifecycle_contract import ACTION_DEFENSIVE_LOCK, ACTION_EXTEND, decide_near_tp_action
from .parquet_store import ParquetTickStore
from .smc_risk import (
    MAX_TP_EXTENSIONS,
    NEAR_TP_TRIGGER_FRACTION,
    check_break_even_trigger,
    classify_close_outcome,
    get_current_session_checkpoint,
    size_volume_for_risk,
)

logger = logging.getLogger(__name__)


def _snap_price(value: Decimal, spec: SymbolSpec) -> Decimal:
    steps = (value / spec.tick_size).quantize(Decimal("1"))
    snapped = steps * spec.tick_size
    quantum = Decimal(1).scaleb(-spec.digits)
    return snapped.quantize(quantum)


_DATA_ERROR_COUNTS: dict[str, int] = {}
_DATA_ERROR_LAST_WARN: dict[str, float] = {}
_DATA_ERROR_WARN_INTERVAL_SECONDS = 300.0


def _note_data_error(kind: str, detail: object) -> None:
    _DATA_ERROR_COUNTS[kind] = _DATA_ERROR_COUNTS.get(kind, 0) + 1
    now = time.monotonic()
    if now - _DATA_ERROR_LAST_WARN.get(kind, -1e9) >= _DATA_ERROR_WARN_INTERVAL_SECONDS:
        _DATA_ERROR_LAST_WARN[kind] = now
        logger.warning(
            "[DATA ERROR] %s: %s (đã gặp %d lần từ khi khởi động; log này giới hạn 1 lần/5 phút)",
            kind, detail, _DATA_ERROR_COUNTS[kind],
        )


def get_data_error_counts() -> dict[str, int]:
    return dict(_DATA_ERROR_COUNTS)


class LiveMT5TradingService(PaperTradingService):

    def __init__(
        self,
        market_data: MT5MarketDataService,
        settings: Settings,
        store: PaperStore,
        effective_config_snapshot: Any | None = None,
    ) -> None:
        super().__init__(store, market_data, effective_config_snapshot=effective_config_snapshot)
        self.settings = settings
        self.magic: int = getattr(settings, "live_magic_number", 888999)
        self.bypass_daily_loss: bool = False
        self._lock = MT5_IPC_LOCK
        self._tracked_positions: dict[int, dict[str, Any]] = {}
        self._sltp_guard_attempts: dict[int, int] = {}
        self._be_attempts: dict[int, int] = {}
        self._tp_ext_attempts: dict[int, int] = {}
        self._pending_close_reconcile: dict[int, dict[str, Any]] = {}
        self._cached_15m_frames: dict[str, tuple[float, Any]] = {}
        self._cached_live_pos_burst: tuple[float, int, Any] | None = None
        self._last_mt5_sync_mono: float = 0.0
        self._last_live_tick_msc: int | None = None
        self._last_live_equity_sample: dict[str, Any] | None = None
        self._captured_checkpoint_keys: set[tuple[int, int]] = set()
        self._initial_sync_done = False
        self._initialized = False

    def _get_ohlcv_store_cached(self, ohlcv_dir: str) -> ParquetOHLCVStore:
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

    def _get_cached_15m_frame(self, symbol: str, origin: str = "manual", ref_time_msc: int | None = None) -> Any:
        sym_key = symbol.strip().casefold()
        now_mono = time.monotonic()

        direct_cached = self._cached_15m_frames.get(sym_key)
        if direct_cached is not None and (now_mono - direct_cached[0]) < 15.0:
            return direct_cached[1]

        target_tf = "15min"
        orig_low = str(origin or "").strip().lower()
        tf_cache = getattr(self, "_target_tf_cache", None)
        if tf_cache is None:
            tf_cache = {}
            self._target_tf_cache = tf_cache
        tf_cache_key = f"{sym_key}:{orig_low}"
        if orig_low.startswith("auto"):
            try:
                from .configs import core_slot_flow_id, core_slot_matching_origins, get_symbol_profile
                from .experimental_flows import read_db_flow_overrides_readonly

                s1_origs = set(core_slot_matching_origins(symbol, 1))
                s2_origs = set(core_slot_matching_origins(symbol, 2))
                s1_fid = core_slot_flow_id(symbol, 1).upper()
                s2_fid = core_slot_flow_id(symbol, 2).upper()
                if orig_low.startswith("auto_") and orig_low not in ("auto_smc", "auto_l1", "auto_l2"):
                    eff_fid = orig_low[5:].upper()
                elif orig_low in s2_origs:
                    eff_fid = s2_fid
                else:
                    eff_fid = s1_fid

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
                        has_sym_state = hasattr(self.store, "has_symbol_auto_state") and self.store.has_symbol_auto_state(symbol)
                        db_exp_tf = ""
                        raw_db = getattr(self.store, "db_path", None)
                        if raw_db is not None and str(raw_db) != ":memory:" and Path(raw_db).exists():
                            ov_map = read_db_flow_overrides_readonly(Path(raw_db))
                            ov_row = ov_map.get(eff_fid)
                            if isinstance(ov_row, dict) and ov_row.get("trigger_tf"):
                                db_exp_tf = str(ov_row["trigger_tf"]).strip()

                        eff_entry = self.effective_config_snapshot.get(eff_fid) if eff_fid else None

                        if orig_low not in (s1_origs | s2_origs):
                            cand_tf = db_exp_tf or (
                                eff_entry.config.trigger_tf if (eff_entry is not None and eff_entry.config.trigger_tf) else ""
                            )
                            if cand_tf:
                                target_tf = cand_tf
                        elif orig_low in s2_origs:
                            cand_tf = db_exp_tf
                            if not cand_tf and has_sym_state:
                                st = self.store.get_auto_state(symbol)
                                cand_tf = str(getattr(st, "l2_trigger_tf", None) or getattr(st, "trigger_tf", "") or "").strip()
                            if not cand_tf and eff_entry is not None and eff_entry.config.trigger_tf:
                                cand_tf = eff_entry.config.trigger_tf
                            if not cand_tf:
                                prof = get_symbol_profile(symbol)
                                if prof is not None:
                                    cand_tf = str(getattr(prof, "l2_trigger_tf", None) or getattr(prof, "trigger_tf", "") or "").strip()
                            if cand_tf:
                                target_tf = cand_tf
                        else:
                            cand_tf = db_exp_tf
                            if not cand_tf and has_sym_state:
                                st = self.store.get_auto_state(symbol)
                                cand_tf = str(getattr(st, "trigger_tf", "") or "").strip()
                            if not cand_tf and eff_entry is not None and eff_entry.config.trigger_tf:
                                cand_tf = eff_entry.config.trigger_tf
                            if not cand_tf:
                                prof = get_symbol_profile(symbol)
                                if prof is not None:
                                    cand_tf = str(getattr(prof, "trigger_tf", "") or "").strip()
                            if cand_tf:
                                target_tf = cand_tf
                        tf_cache[tf_cache_key] = (now_mono, target_tf)
            except Exception as exc:
                _note_data_error("trigger_tf_lookup", exc)
                target_tf = "15min"

        from .experimental_flows import TIMEFRAMES as _EXP_TIMEFRAMES

        eff_ref_msc = int(ref_time_msc) if (ref_time_msc is not None and int(ref_time_msc) > 0) else int(time.time() * 1000)
        tf_delta = _EXP_TIMEFRAMES.get(target_tf, pd.Timedelta(minutes=15))
        tf_ms = max(1, int(tf_delta.total_seconds() * 1000))
        key_prefix = f"{sym_key}:{target_tf}:"
        bucket_cache_key = f"{key_prefix}{eff_ref_msc // tf_ms}"
        cached = self._cached_15m_frames.get(bucket_cache_key)
        if cached is not None and (now_mono - cached[0]) < 15.0:
            return cached[1]

        ref_ts = pd.Timestamp(eff_ref_msc, unit="ms", tz="UTC")
        frame = None
        ohlcv_dir = getattr(self.settings, "ohlcv_dir", "data/ohlcv")
        store_ohlcv = self._get_ohlcv_store_cached(ohlcv_dir)
        for tf_try in ([target_tf, "15min"] if target_tf != "15min" else ["15min"]):
            try:
                raw_frame = store_ohlcv.load_frame(tf_try, symbol)
                tf_try_delta = _EXP_TIMEFRAMES.get(tf_try, pd.Timedelta(minutes=15))
                needs_fetch = raw_frame is None or raw_frame.empty or len(raw_frame) < 14
                if not needs_fetch and "datetime" in raw_frame.columns and tf_try in _EXP_TIMEFRAMES:
                    dt_probe = pd.to_datetime(raw_frame["datetime"], utc=True, errors="coerce")
                    closed_probe = raw_frame.loc[dt_probe + tf_try_delta <= ref_ts]
                    if len(closed_probe) < 14:
                        needs_fetch = True
                    else:
                        latest_closed_end = dt_probe.loc[closed_probe.index].max() + tf_try_delta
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
                        dt_col = pd.to_datetime(raw_frame["datetime"], utc=True, errors="coerce")
                        if dt_col.notna().any() and dt_col.min() <= ref_ts:
                            closed_only = raw_frame.loc[dt_col + tf_try_delta <= ref_ts]
                            if len(closed_only) >= 14:
                                cand_frame = closed_only.tail(60).reset_index(drop=True)
                    elif len(raw_frame) >= 14:
                        cand_frame = raw_frame.tail(60).reset_index(drop=True)
                    if cand_frame is not None and len(cand_frame) >= 14:
                        frame = cand_frame
                        break
            except Exception as exc:
                _note_data_error("ohlcv_frame_load", f"{tf_try}/{symbol}: {exc}")
        if frame is not None and not getattr(frame, "empty", True):
            for stale_k in [k for k in self._cached_15m_frames if k.startswith(key_prefix)]:
                self._cached_15m_frames.pop(stale_k, None)
            self._cached_15m_frames[bucket_cache_key] = (now_mono, frame)
        return frame

    @staticmethod
    def _initial_risk_if_protective(side: Side, entry: Decimal, sl: Decimal) -> Decimal | None:
        if sl <= Decimal("0"):
            return None
        if side == "buy" and sl < entry:
            return entry - sl
        if side == "sell" and sl > entry:
            return sl - entry
        return None

    @staticmethod
    def _clean_volume(val: float | Decimal | str) -> Decimal:
        d = Decimal(str(val)).quantize(Decimal("0.0001")).normalize()
        return Decimal("0") if d == 0 else Decimal(format(d, "f"))

    def _hydrate_tracked_meta(
        self,
        ticket: int,
        side: Side,
        entry: Decimal,
        current_sl: Decimal,
        origin: str,
        pos_obj: PaperPosition,
    ) -> dict[str, Any]:
        lc = None
        try:
            lc = self.store.get_position_lifecycle(str(ticket))
        except Exception as exc:
            logger.warning(
                "Không thể khôi phục trạng thái vòng đời vị thế #%s từ SQLite: %s",
                ticket,
                exc,
            )
            lc = None
        lc_risk = lc.get("initial_risk") if lc else None
        init_risk = lc_risk if (lc_risk is not None and lc_risk > Decimal("0")) else self._initial_risk_if_protective(side, entry, current_sl)
        if init_risk is not None and lc_risk is None:
            try:
                self.store.save_position_lifecycle(str(ticket), initial_risk=init_risk)
            except Exception:
                pass
        tp_ext_val = int(lc.get("tp_extensions", 0) or 0) if lc else 0
        def_locked_val = bool(lc.get("defensive_locked", False)) if lc else False
        sl_at_or_past_entry = (
            (side == "buy" and entry > Decimal("0") and current_sl >= entry)
            or (side == "sell" and current_sl > Decimal("0") and current_sl <= entry)
        )
        return {
            "position": pos_obj,
            "be_done": bool(sl_at_or_past_entry or tp_ext_val > 0 or def_locked_val),
            "origin": origin,
            "initial_risk": init_risk,
            "tp_extensions": tp_ext_val,
            "partial_tp_done": bool(lc.get("partial_tp_done", False)) if lc else False,
            "defensive_locked": def_locked_val,
        }

    @staticmethod
    def _opposing_htf_levels(symbol: str, side: Side, htf_frame: Any = None, at_utc: Any = None) -> list[float]:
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
        except Exception as exc:
            _note_data_error("htf_opposing_levels", f"{symbol}: {exc}")
            return []

    def _position_origin(self, p: Any) -> str:
        p_comment = str(getattr(p, "comment", "") or "").strip()
        if p_comment == "SMC_manual":
            return "manual"
        if p_comment == "SMC_flow_BOSS":
            return "flow_BOSS"
        if p_comment.startswith("SMC_auto_") and len(p_comment) > len("SMC_auto_"):
            return p_comment[4:]
        ticket = getattr(p, "ticket", None)
        if ticket is not None:
            stored = self._safe_position_origin(str(int(ticket)), None)
            if stored and stored not in ("legacy", "unknown"):
                return stored
        p_magic = getattr(p, "magic", None)
        if p_magic is not None and not isinstance(p_magic, bool) and isinstance(p_magic, (int, float)) and int(p_magic) == int(self.magic):
            from .configs import core_slot_primary_origin, is_forex_l2_only_symbol

            sym_up = str(getattr(p, "symbol", "") or "").strip().upper()
            slot = 2 if is_forex_l2_only_symbol(sym_up) else 1
            return core_slot_primary_origin(sym_up, slot)
        return "manual"

    def _snap_for_symbol(self, symbol: str, value: Decimal, fallback_digits: int = 5) -> Decimal:
        try:
            spec = self._get_supported_spec(symbol)
            return _snap_price(value, spec)
        except Exception:
            if mt5 is not None:
                with self._lock:
                    info = mt5.symbol_info(symbol)
                if info is not None and getattr(info, "trade_tick_size", 0):
                    tick_sz = Decimal(str(info.trade_tick_size))
                    if tick_sz > 0:
                        eff_digits = int(getattr(info, "digits", fallback_digits) or fallback_digits)
                        steps = (value / tick_sz).quantize(Decimal("1"))
                        return (steps * tick_sz).quantize(Decimal(1).scaleb(-eff_digits))
            quantum = Decimal(1).scaleb(-fallback_digits)
            return value.quantize(quantum)

    def _get_atr_15m(self, symbol: str, ref_time_msc: int | None = None) -> float | None:
        try:
            eval_frame = self._get_cached_15m_frame(symbol, origin="manual", ref_time_msc=ref_time_msc)
            if eval_frame is None or getattr(eval_frame, "empty", True) or len(eval_frame) < 14:
                eff_ref_msc = int(ref_time_msc) if (ref_time_msc is not None and int(ref_time_msc) > 0) else int(time.time() * 1000)
                ref_ts = pd.Timestamp(eff_ref_msc, unit="ms", tz="UTC")
                ohlcv_dir = getattr(self.settings, "ohlcv_dir", "data/ohlcv")
                frame = self._get_ohlcv_store_cached(ohlcv_dir).load_frame("15min", symbol)
                if frame is None or frame.empty or len(frame) < 14:
                    fetch_sync = getattr(self.market_data, "fetch_rates_sync", None)
                    if callable(fetch_sync):
                        frame = fetch_sync(symbol, "15min", count=55)
                if frame is not None and not frame.empty:
                    eval_frame = frame
                    if "datetime" in frame.columns:
                        dt_col = pd.to_datetime(frame["datetime"], utc=True, errors="coerce")
                        if dt_col.notna().any() and dt_col.min() <= ref_ts:
                            eval_frame = frame.loc[dt_col + pd.Timedelta(minutes=15) <= ref_ts]
            if eval_frame is not None and not eval_frame.empty and len(eval_frame) >= 14:
                series = atr(eval_frame, period=14)
                if not series.empty:
                    val = float(series.iloc[-1])
                    if math.isfinite(val) and val > 0:
                        return val
        except Exception as exc:
            _note_data_error("atr_15m", f"{symbol}: {exc}")
        return None

    def _compute_auto_swing_sl_tp(
        self,
        p: Any,
        side: Side,
        entry: Decimal,
        current_sl: Decimal,
        current_tp: Decimal,
        quote: Quote | None = None,
    ) -> tuple[Decimal, Decimal, bool, bool]:
        need_sl = current_sl <= Decimal("0")
        need_tp = current_tp <= Decimal("0")
        if not need_sl and not need_tp:
            return current_sl, current_tp, False, False

        from .configs import PRIMARY_RR, US_SESSION_HOURS_UTC, US_SESSION_MAX_SL_MULT, get_risk_profile

        sym_upper = str(p.symbol).strip().upper()
        if any(
            c in sym_upper
            for c in (
                "BTC", "ETH", "XAU", "GOLD", "USTEC", "NAS100", "USOIL", "WTI",
                "JPY", "EUR", "GBP", "AUD", "NZD", "USD", "CHF", "CAD",
            )
        ):
            rprof = get_risk_profile(sym_upper)
            sl_min = Decimal(str(rprof.min_dist))
            sl_max = Decimal(str(rprof.max_dist))
            tp_floor = Decimal(str(rprof.tp_floor))
            tp_ceiling = Decimal(str(rprof.tp_ceiling))
        else:
            sl_min = max(entry * Decimal("0.002"), Decimal("0.0010"))
            sl_max = max(entry * Decimal("0.008"), sl_min * Decimal("2"))
            tp_floor = sl_min * Decimal("1.5")
            tp_ceiling = sl_max * Decimal("2.0")

        curr_hour_utc = datetime.now(timezone.utc).hour
        if US_SESSION_HOURS_UTC[0] <= curr_hour_utc <= US_SESSION_HOURS_UTC[1]:
            sl_min = sl_min * US_SESSION_MAX_SL_MULT
            sl_max = sl_max * US_SESSION_MAX_SL_MULT

        q = quote or self.market_data.get_latest_quote(p.symbol)
        q_ref_msc = int(getattr(q, "time_msc", 0) or 0) if q is not None else None
        atr_val = self._get_atr_15m(p.symbol, ref_time_msc=q_ref_msc)
        if atr_val is not None and atr_val > 0:
            raw_sl_dist = Decimal(str(round(atr_val, 5))) * Decimal("1.2")
        else:
            raw_sl_dist = sl_min * Decimal("1.5")
        sl_dist = max(sl_min, min(sl_max, raw_sl_dist))

        curr_px_raw = getattr(p, "price_current", None)
        fallback_px = Decimal(str(curr_px_raw)) if curr_px_raw else entry
        bid = q.bid if q is not None else fallback_px
        ask = q.ask if q is not None else fallback_px

        if need_sl:
            if side == "buy":
                candidate_sl = min(entry - sl_dist, bid - sl_min)
            else:
                candidate_sl = max(entry + sl_dist, ask + sl_min)
            final_sl = self._snap_for_symbol(p.symbol, candidate_sl)
        else:
            final_sl = current_sl

        if need_tp:
            eff_risk = abs(entry - final_sl) if final_sl > Decimal("0") else sl_dist
            raw_tp_dist = eff_risk * Decimal(str(PRIMARY_RR))
            tp_dist = max(tp_floor, min(tp_ceiling, raw_tp_dist))
            if side == "buy":
                candidate_tp = max(entry + tp_dist, ask + tp_floor)
            else:
                candidate_tp = min(entry - tp_dist, bid - tp_floor)
            final_tp = self._snap_for_symbol(p.symbol, candidate_tp)
        else:
            final_tp = current_tp

        return final_sl, final_tp, need_sl, need_tp

    def _ensure_position_sl_tp_on_mt5(
        self,
        p: Any,
        side: Side,
        quote: Quote | None = None,
    ) -> tuple[Decimal, Decimal, bool, bool]:
        entry = Decimal(str(p.price_open))
        current_sl = Decimal(str(p.sl))
        current_tp = Decimal(str(p.tp))
        if current_sl > Decimal("0") and current_tp > Decimal("0"):
            return current_sl, current_tp, False, False
        if mt5 is None:
            return current_sl, current_tp, False, False
        if not bool(getattr(self.settings, "protect_manual_positions", False)) and self._position_origin(p) == "manual":
            return current_sl, current_tp, False, False

        ticket = int(p.ticket)
        now_msc = int(time.time() * 1000)
        last_try = self._sltp_guard_attempts.get(ticket, 0)
        if now_msc - last_try < 10_000:
            return current_sl, current_tp, False, False

        new_sl, new_tp, auto_sl, auto_tp = self._compute_auto_swing_sl_tp(
            p, side, entry, current_sl, current_tp, quote=quote
        )
        if not auto_sl and not auto_tp:
            return current_sl, current_tp, False, False

        self._sltp_guard_attempts[ticket] = now_msc
        req_modify = {
            "action": getattr(mt5, "TRADE_ACTION_SLTP", 6),
            "position": ticket,
            "symbol": p.symbol,
            "sl": float(new_sl),
            "tp": float(new_tp),
        }
        res_mod = mt5.order_send(req_modify)
        self._cached_live_pos_burst = None
        if res_mod is not None and getattr(res_mod, "retcode", -1) == getattr(mt5, "TRADE_RETCODE_DONE", 10009):
            logger.info(
                "🛡️ [LIVE MT5] Đã tự động gắn bảo vệ ATR Swing cho Ticket #%s (%s %s): SL=%s, TP=%s",
                ticket, side.upper(), p.symbol, new_sl, new_tp,
            )
            self._sltp_guard_attempts.pop(ticket, None)
            return new_sl, new_tp, auto_sl, auto_tp

        retcode = getattr(res_mod, "retcode", -1) if res_mod is not None else -1
        comment = getattr(res_mod, "comment", "Unknown") if res_mod is not None else "None"
        logger.warning(
            "Không thể tự gắn SL/TP cho Ticket #%s (%s): retcode=%s, comment=%s",
            ticket, p.symbol, retcode, comment,
        )
        return current_sl, current_tp, False, False

    def _account_currency(self) -> str:
        if mt5 is not None:
            with self._lock:
                account = mt5.account_info()
            if account is not None:
                return str(getattr(account, "currency", "USD") or "USD").strip().upper()
        return "USD"

    def _convert_deal_profit_to_usd(self, profit: Decimal | float | int) -> Decimal:
        val = Decimal(str(profit))
        if self._account_currency() in ("USC", "CENT", "CENTS", "EUC"):
            return val / Decimal("100")
        return val

    @staticmethod
    def _log_order_send_failure(
        action_label: str,
        ticket: int,
        symbol: str,
        res: Any,
        req: dict[str, Any],
    ) -> None:
        retcode = getattr(res, "retcode", -1) if res is not None else -1
        comment = getattr(res, "comment", "Unknown") if res is not None else "None"
        last_err = mt5.last_error() if mt5 is not None and hasattr(mt5, "last_error") else None
        logger.warning(
            "[LIVE MT5] %s thất bại cho Ticket #%s (%s): retcode=%s, comment=%s, last_error=%s, sl=%s, tp=%s, price=%s",
            action_label,
            ticket,
            symbol,
            retcode,
            comment,
            last_err,
            req.get("sl"),
            req.get("tp"),
            req.get("price"),
        )

    @staticmethod
    def _mt5_const(name: str, default: int) -> int:
        if mt5 is None:
            return default
        val = getattr(mt5, name, default)
        return val if isinstance(val, int) else default

    @staticmethod
    def _count_out_deals(deals: Any) -> int:
        if not deals or len(deals) < 2:
            return 0
        ordered = sorted(
            list(deals),
            key=lambda d: int(getattr(d, "time_msc", 0) or (getattr(d, "time", 0) or 0) * 1000),
        )
        if any(isinstance(getattr(d, "entry", None), int) for d in ordered):
            out_deals = [d for d in ordered if getattr(d, "entry", None) in (1, 2, 3)]
            return len(out_deals) if out_deals else max(0, len(ordered) - 1)
        return max(0, len(ordered) - 1)

    def _resolve_live_runner_close_meta(
        self,
        ticket: int,
        deals: Any,
        reason: str,
        realized_pnl: Decimal,
        tracked_meta: dict[str, Any] | None = None,
        *,
        explicit_note: str | None = None,
        explicit_meta: dict[str, Any] | None = None,
    ) -> tuple[str | None, dict[str, Any] | None]:
        if explicit_note is not None or explicit_meta is not None:
            return explicit_note, explicit_meta
        if reason != "stop_loss" or realized_pnl <= Decimal("0"):
            return None, None
        had_partial = self._count_out_deals(deals) >= 2
        if not had_partial and isinstance(tracked_meta, dict) and tracked_meta.get("partial_tp_done"):
            had_partial = True
        if not had_partial and hasattr(self.store, "get_position_lifecycle"):
            try:
                lc = self.store.get_position_lifecycle(str(ticket))
                if isinstance(lc, dict) and lc.get("partial_tp_done"):
                    had_partial = True
            except Exception:
                pass
        if not had_partial:
            return None, None
        note = "partial_tp_runner_sl"
        return note, {
            "close_source": "auto",
            "close_reason_code": note,
            "close_note": note,
        }

    def _store_live_closed_position(
        self,
        position_id: str,
        trade: PaperTrade,
        *,
        close_note: str | None = None,
        close_meta: dict[str, Any] | None = None,
    ) -> None:
        try:
            self.store.close_position(
                position_id,
                trade,
                aggregate_partial=False,
                close_note=close_note,
                close_meta=close_meta,
                pnl_currency="USD",
            )
            return
        except TypeError:
            pass
        self.store.close_position(
            position_id,
            trade,
            aggregate_partial=False,
            close_note=close_note,
            close_meta=close_meta,
        )

    def _require_fresh_quote(self, symbol: str) -> Quote:
        if getattr(self.market_data, "connected", False) is not True:
            raise TradingUnavailableError("MT5 chưa kết nối; tạm khóa mở lệnh Live để an toàn.")
        quote = self.market_data.get_latest_quote(symbol)
        if quote is None:
            raise PaperTradingError(f"Không có báo giá cho symbol {symbol}.")
        try:
            bid = Decimal(str(quote.bid))
            ask = Decimal(str(quote.ask))
        except Exception as exc:
            raise TradingUnavailableError(f"Báo giá {symbol} không hợp lệ: {exc}") from exc
        if not (bid.is_finite() and ask.is_finite() and bid > Decimal("0") and ask >= bid):
            raise TradingUnavailableError(
                f"Báo giá {symbol} không hợp lệ (bid={quote.bid}, ask={quote.ask})."
            )
        age_fn = getattr(self.market_data, "get_quote_age_seconds", None)
        if callable(age_fn):
            age = age_fn(symbol)
            if age is None:
                raise TradingUnavailableError(
                    f"Không xác định được độ tươi báo giá {symbol}; chặn mở lệnh Live."
                )
            if self._is_real_number(age):
                age_f = float(age)
                if not math.isfinite(age_f) or age_f < 0.0 or age_f > float(MAX_QUOTE_AGE_SECONDS):
                    raise TradingUnavailableError(
                        f"Báo giá {symbol} đã cũ ({age_f:.1f}s > {MAX_QUOTE_AGE_SECONDS}s); chặn mở lệnh Live."
                    )
        return quote
    @staticmethod
    def _has_closing_deal(deals: Any) -> bool:
        if not deals or len(deals) < 2:
            return False
        ordered = sorted(
            list(deals),
            key=lambda d: int(getattr(d, "time_msc", 0) or (getattr(d, "time", 0) or 0) * 1000),
        )
        if any(isinstance(getattr(d, "entry", None), int) for d in ordered):
            return any(getattr(d, "entry", None) in (1, 2, 3) for d in ordered)
        return True

    def _mark_pending_close_reconcile(self, ticket: int, symbol: str, deals: Any) -> None:
        prev = self._pending_close_reconcile.get(ticket) or {}
        attempts = int(prev.get("attempts", 0)) + 1
        cnt = 0 if not deals else len(deals)
        self._pending_close_reconcile[ticket] = {
            "symbol": symbol,
            "attempts": attempts,
            "deals_count": cnt,
            "updated_at_msc": int(time.time() * 1000),
        }
        _note_data_error(
            "deal_reconcile_pending",
            f"Ticket #{ticket} ({symbol}) đã rời danh sách mở MT5 nhưng history_deals_get chưa có deal đóng hợp lệ "
            f"(count={cnt}); giữ pending-reconciliation.",
        )

    def _summarize_closed_deals(
        self,
        deals: Any,
        pos: PaperPosition,
    ) -> tuple[Decimal, Decimal, int, str, Decimal]:
        exit_price = pos.entry_price
        realized_pnl = Decimal("0")
        reason = "manual"
        closed_at_msc = int(time.time() * 1000)
        total_vol = pos.volume

        if not deals or len(deals) < 2:
            return exit_price, realized_pnl, closed_at_msc, reason, total_vol

        ordered_deals = sorted(
            list(deals),
            key=lambda d: int(getattr(d, "time_msc", 0) or (getattr(d, "time", 0) or 0) * 1000),
        )
        has_entry_tags = any(isinstance(getattr(d, "entry", None), int) for d in ordered_deals)
        if has_entry_tags:
            out_deals = [d for d in ordered_deals if getattr(d, "entry", None) in (1, 2, 3)]
            in_deals = [d for d in ordered_deals if getattr(d, "entry", None) == 0]
            if not out_deals:
                out_deals = ordered_deals[1:]
                in_deals = ordered_deals[:1]
        else:
            in_deals = ordered_deals[:1]
            out_deals = ordered_deals[1:]

        raw_profit_sum = Decimal("0")
        weighted_px_sum = Decimal("0")
        vol_sum = Decimal("0")
        for d in in_deals:
            for extra_attr in ("swap", "commission", "fee"):
                ex_val = getattr(d, extra_attr, 0.0)
                if isinstance(ex_val, (int, float, Decimal)):
                    raw_profit_sum += Decimal(str(ex_val))
        for d in out_deals:
            p_val = getattr(d, "profit", 0.0)
            if isinstance(p_val, (int, float, Decimal)):
                raw_profit_sum += Decimal(str(p_val))
            for extra_attr in ("swap", "commission", "fee"):
                ex_val = getattr(d, extra_attr, 0.0)
                if isinstance(ex_val, (int, float, Decimal)):
                    raw_profit_sum += Decimal(str(ex_val))
            d_vol = getattr(d, "volume", None)
            d_px = getattr(d, "price", None)
            if isinstance(d_vol, (int, float, Decimal)) and isinstance(d_px, (int, float, Decimal)) and float(d_vol) > 0:
                v_dec = Decimal(str(d_vol))
                vol_sum += v_dec
                weighted_px_sum += v_dec * Decimal(str(d_px))

        close_deal = out_deals[-1]
        last_px = Decimal(str(close_deal.price))
        exit_price = (weighted_px_sum / vol_sum).quantize(Decimal("0.00001")) if len(out_deals) > 1 and vol_sum > Decimal("0") else last_px
        if vol_sum > total_vol:
            total_vol = vol_sum
        realized_pnl = self._convert_deal_profit_to_usd(raw_profit_sum)
        t_msc = getattr(close_deal, "time_msc", None)
        closed_at_msc = int(t_msc) if isinstance(t_msc, (int, float)) else int(time.time() * 1000)

        deal_reason = getattr(close_deal, "reason", -1)
        deal_reason_int = deal_reason if isinstance(deal_reason, int) else -1
        if deal_reason_int == self._mt5_const("DEAL_REASON_SL", 4):
            reason = "stop_loss"
        elif deal_reason_int == self._mt5_const("DEAL_REASON_TP", 5):
            reason = "take_profit"
        elif deal_reason_int in (
            self._mt5_const("DEAL_REASON_CLIENT", 0),
            self._mt5_const("DEAL_REASON_MOBILE", 1),
            self._mt5_const("DEAL_REASON_WEB", 2),
        ):
            reason = "manual"
        else:
            if pos.side == "buy":
                if pos.take_profit > 0 and last_px >= pos.take_profit:
                    reason = "take_profit"
                elif pos.stop_loss > 0 and last_px <= pos.stop_loss:
                    reason = "stop_loss"
            else:
                if pos.take_profit > 0 and last_px <= pos.take_profit:
                    reason = "take_profit"
                elif pos.stop_loss > 0 and last_px >= pos.stop_loss:
                    reason = "stop_loss"

        return exit_price, realized_pnl, closed_at_msc, reason, total_vol

    def initialize(self) -> None:
        with self._lock:
            if self._initialized:
                return
            if mt5 is None:
                raise RuntimeError("MetaTrader5 library chưa được cài đặt để chạy Live Trading.")
            account = mt5.account_info()
            if account is None:
                kwargs = {}
                if getattr(self.settings, "mt5_login", None):
                    kwargs["login"] = self.settings.mt5_login
                if getattr(self.settings, "mt5_password", None):
                    kwargs["password"] = self.settings.mt5_password
                if getattr(self.settings, "mt5_server", None):
                    kwargs["server"] = self.settings.mt5_server
                if getattr(self.settings, "mt5_terminal_path", None):
                    kwargs["path"] = self.settings.mt5_terminal_path
                mt5.initialize(**kwargs)
                account = mt5.account_info()
            if account is None:
                code, msg = mt5.last_error() if hasattr(mt5, "last_error") else (-1, "Unknown")
                raise RuntimeError(
                    f"Chưa đăng nhập MT5 terminal hoặc terminal chưa được kết nối broker (mã {code}: {msg})."
                )

            logger.info(
                "🚀 [LIVE MT5] Dịch vụ Live Trading đã sẵn sàng! TK: #%s (%s), Equity: %s, Đòn bẩy: 1:%s, Magic: %s",
                account.login,
                account.company,
                account.equity,
                account.leverage,
                self.magic,
            )

            try:
                self.sync_positions_with_mt5()
                logger.info("🛡️ [LIVE MT5] Đã phục hồi %s vị thế đang mở từ MT5.", len(self._tracked_positions))
            except Exception as rec_err:
                logger.warning("Không thể đọc danh sách vị thế MT5 hiện tại: %s", rec_err)

            self._initialized = True

    def ensure_ready(self) -> tuple[bool, str | None]:
        with self._lock:
            if self.effective_config_snapshot.degraded:
                try:
                    self.effective_config_snapshot = resolve_effective_config_snapshot(
                        db_path=self.store.db_path
                    )
                except Exception:
                    pass
            if self.effective_config_snapshot.degraded:
                return False, "CONFIG_DEGRADED: " + "; ".join(
                    self.effective_config_snapshot.degraded_reasons
                )
            if not self._initialized:
                try:
                    self.initialize()
                except Exception as exc:
                    return False, str(exc)
            snap = self.live_account_snapshot()
            if snap.get("ok"):
                return True, None
            return False, str(snap.get("error") or "Không đọc được tài khoản MT5.")

    async def recover(self) -> None:
        self.store.initialize()
        auto_state = self.store.get_auto_state()
        self.bypass_daily_loss = getattr(auto_state, "bypass_daily_loss", False)
        saved_symbol = self.store.get_selected_symbol()
        if saved_symbol and saved_symbol.strip():
            self._selected_symbol = saved_symbol.strip()
        try:
            self._refresh_specs()
            if self._specs:
                req_key = self._selected_symbol.casefold()
                if req_key not in self._specs:
                    first_spec = next(iter(self._specs.values()))
                    self._selected_symbol = first_spec.symbol
                    self.store.save_selected_symbol(self._selected_symbol)
                self._update_watchlist()
        except Exception as exc:
            logger.debug("[LIVE MT5] Chưa lấy được danh sách symbol MT5 khi khởi động: %s", exc)
        if self._initialized:
            try:
                self.sync_positions_with_mt5()
            except Exception as exc:
                logger.warning("[LIVE MT5] Không thể đồng bộ vị thế khi recover: %s", exc)
        self.recovery_complete = True
        self.recovery_error = None

    def sync_positions_with_mt5(self, *, min_interval_sec: float = 0.0) -> None:
        if mt5 is None:
            return
        if (
            min_interval_sec > 0.0
            and self._initial_sync_done
            and (time.monotonic() - self._last_mt5_sync_mono) < min_interval_sec
        ):
            return
        with self._lock:
            if (
                min_interval_sec > 0.0
                and self._initial_sync_done
                and (time.monotonic() - self._last_mt5_sync_mono) < min_interval_sec
            ):
                return
            try:
                is_initial_boot = not self._initial_sync_done
                open_deals = mt5.positions_get()
                if open_deals is None:
                    return

                live_tickets: dict[int, Any] = {}
                watchlist_changed = False
                for p in open_deals:
                    ticket = int(p.ticket)
                    live_tickets[ticket] = p
                    self._pending_close_reconcile.pop(ticket, None)
                    origin = self._position_origin(p)
                    side: Side = "buy" if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0) else "sell"

                    eff_sl, eff_tp, auto_sl, auto_tp = self._ensure_position_sl_tp_on_mt5(p, side)

                    pos_obj = PaperPosition(
                        position_id=str(ticket),
                        symbol=p.symbol,
                        side=side,
                        volume=self._clean_volume(p.volume),
                        entry_price=self._snap_for_symbol(p.symbol, Decimal(str(p.price_open))),
                        stop_loss=eff_sl,
                        take_profit=eff_tp,
                        opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else int(time.time() * 1000),
                        margin_used=Decimal("0"),
                    )
                    was_tracked = ticket in self._tracked_positions
                    if not was_tracked:
                        self._tracked_positions[ticket] = self._hydrate_tracked_meta(
                            ticket, side, pos_obj.entry_price, eff_sl, origin, pos_obj
                        )
                    else:
                        self._tracked_positions[ticket]["position"] = pos_obj
                        self._tracked_positions[ticket]["origin"] = origin
                        if self._tracked_positions[ticket].get("initial_risk") is None:
                            init_r = self._initial_risk_if_protective(side, pos_obj.entry_price, eff_sl)
                            self._tracked_positions[ticket]["initial_risk"] = init_r
                            if init_r is not None:
                                try:
                                    self.store.save_position_lifecycle(str(ticket), initial_risk=init_r)
                                except Exception:
                                    pass

                    is_new_in_db = False
                    try:
                        is_new_in_db = self.store.upsert_live_position(pos_obj, origin=origin)
                        if is_new_in_db:
                            watchlist_changed = True
                    except Exception as up_err:
                        logger.warning("Không thể đồng bộ vị thế #%s vào SQLite: %s", ticket, up_err)

                    if is_new_in_db and not is_initial_boot and origin != "manual":
                        notify_position_opened(self.settings, pos_obj, origin=origin)
                    if auto_sl or auto_tp:
                        notify_auto_sltp_attached(
                            self.settings, pos_obj, auto_sl=auto_sl, auto_tp=auto_tp
                        )

                open_in_store = self.store.get_open_positions()
                for pos in open_in_store:
                    ticket_id = int(pos.position_id) if pos.position_id.isdigit() else None
                    if ticket_id is not None and ticket_id not in live_tickets:
                        deals = mt5.history_deals_get(position=ticket_id)
                        if not self._has_closing_deal(deals):
                            self._mark_pending_close_reconcile(ticket_id, pos.symbol, deals)
                            continue
                        self._pending_close_reconcile.pop(ticket_id, None)
                        exit_price, realized_pnl, closed_at_msc, reason, total_vol = (
                            self._summarize_closed_deals(deals, pos)
                        )
                        from dataclasses import replace as _dc_replace

                        recorded_pos = _dc_replace(pos, volume=total_vol) if total_vol > pos.volume else pos
                        trade = PaperTrade(
                            position=recorded_pos,
                            exit_price=exit_price,
                            closed_at_msc=closed_at_msc,
                            reason=reason,
                            realized_pnl=realized_pnl,
                        )
                        tracked_meta = self._tracked_positions.get(ticket_id) or {}
                        closed_origin = self._safe_position_origin(pos.position_id, tracked_meta.get("origin"))
                        auto_note, auto_meta = self._resolve_live_runner_close_meta(
                            ticket_id,
                            deals,
                            reason,
                            realized_pnl,
                            tracked_meta,
                        )
                        self._store_live_closed_position(
                            pos.position_id,
                            trade,
                            close_note=auto_note,
                            close_meta=auto_meta,
                        )
                        self._tracked_positions.pop(ticket_id, None)
                        self._sltp_guard_attempts.pop(ticket_id, None)
                        self._be_attempts.pop(ticket_id, None)
                        self._tp_ext_attempts.pop(ticket_id, None)
                        sync_notify_kw: dict[str, Any] = {}
                        if auto_note:
                            sync_notify_kw["close_note"] = auto_note
                        notify_position_closed(self.settings, trade, origin=closed_origin, **sync_notify_kw)
                        try:
                            export_trade_history_md(self.store)
                        except Exception:
                            pass
                        watchlist_changed = True
                        logger.info(
                            "🛡️ [LIVE MT5] Tự động đồng bộ đóng vị thế #%s trong SQLite: Exit=%s, PnL=%s USD, Lý do=%s",
                            ticket_id,
                            exit_price,
                            realized_pnl,
                            reason,
                        )

                still_open_tickets = {
                    int(pos.position_id)
                    for pos in self.store.get_open_positions()
                    if pos.position_id.isdigit()
                }
                active_keep = set(live_tickets.keys()) | set(self._pending_close_reconcile.keys()) | still_open_tickets
                for stale_t in [t for t in list(self._tracked_positions.keys()) if t not in active_keep]:
                    self._tracked_positions.pop(stale_t, None)
                for attempt_map in (self._sltp_guard_attempts, self._be_attempts, self._tp_ext_attempts):
                    for stale_t in [t for t in list(attempt_map.keys()) if t not in active_keep]:
                        attempt_map.pop(stale_t, None)

                self._initial_sync_done = True
                self._last_mt5_sync_mono = time.monotonic()
                if watchlist_changed:
                    try:
                        self._update_watchlist()
                    except Exception:
                        pass
            except Exception as sync_err:
                logger.warning("Không thể đồng bộ vị thế với MT5: %s", sync_err)

    @staticmethod
    def _is_real_number(val: Any) -> bool:
        return not isinstance(val, bool) and isinstance(val, (int, float, Decimal))

    @classmethod
    def _extract_mt5_time_msc(cls, item: Any) -> int | None:
        t_msc = getattr(item, "time_msc", None)
        if cls._is_real_number(t_msc) and int(t_msc) > 0:
            return int(t_msc)
        t_sec = getattr(item, "time", None)
        if cls._is_real_number(t_sec) and int(t_sec) > 0:
            return int(float(t_sec) * 1000)
        return None

    def _authoritative_mt5_account(self) -> tuple[Any, int, str, Decimal, Decimal]:
        if mt5 is None:
            raise TradingUnavailableError("MetaTrader5 không khả dụng để xác định baseline equity Live.")
        try:
            account = mt5.account_info()
        except Exception as exc:
            _note_data_error("mt5_account_info", exc)
            raise TradingUnavailableError(f"mt5.account_info() lỗi khi tính baseline Live: {exc}") from exc
        if account is None:
            raise TradingUnavailableError("mt5.account_info() trả None; không thể xác định baseline equity Live.")
        raw_bal = getattr(account, "balance", None)
        raw_eq = getattr(account, "equity", None)
        if not self._is_real_number(raw_bal) or not self._is_real_number(raw_eq):
            raise TradingUnavailableError("MT5 account balance/equity không hợp lệ để dựng baseline Live.")
        try:
            bal = Decimal(str(raw_bal))
            eq = Decimal(str(raw_eq))
        except (InvalidOperation, ValueError, TypeError) as exc:
            raise TradingUnavailableError(f"Không parse được balance/equity MT5: {exc}") from exc
        if not bal.is_finite() or not eq.is_finite():
            raise TradingUnavailableError("MT5 account balance/equity không hữu hạn.")
        raw_login = getattr(account, "login", 0)
        acc_login = int(raw_login) if self._is_real_number(raw_login) else 0
        raw_ccy = getattr(account, "currency", "USD")
        acc_ccy = str(raw_ccy).strip().upper() if isinstance(raw_ccy, str) and raw_ccy.strip() else "USD"
        return account, acc_login, acc_ccy, bal, eq

    @staticmethod
    def _max_live_boundary_quote_age_ms(symbol: str, timestamp_msc: int) -> int:
        if not is_crypto_24_7(symbol):
            dt_utc = datetime.fromtimestamp(timestamp_msc / 1000, timezone.utc)
            wd = dt_utc.weekday()
            is_weekend_closed = (
                (wd == 4 and (dt_utc.hour > 21 or (dt_utc.hour == 21 and dt_utc.minute >= 55)))
                or wd == 5
                or (wd == 6 and (dt_utc.hour < 22 or (dt_utc.hour == 22 and dt_utc.minute <= 15)))
            )
            if is_weekend_closed:
                return 72 * 3600 * 1000
        return 300_000

    def _live_historical_quote(self, symbol: str, timestamp_msc: int) -> Quote:
        flush_fn = getattr(self.market_data, "_flush_pending_parquet_sync", None)
        if callable(flush_fn):
            try:
                flush_fn()
            except Exception:
                pass

        max_age_ms = self._max_live_boundary_quote_age_ms(symbol, timestamp_msc)
        ts_dt = datetime.fromtimestamp(timestamp_msc / 1000, timezone.utc)
        lookback_start = ts_dt - timedelta(milliseconds=max_age_ms + 60_000)

        try:
            parquet_dir = getattr(self.settings, "parquet_dir", None) or self.market_data.settings.parquet_dir
            tick_store = ParquetTickStore(parquet_dir)
            frame = tick_store.load_range_sync(symbol, lookback_start, ts_dt)
            if not frame.empty:
                eligible = frame.loc[frame["time_msc"] <= timestamp_msc]
                if not eligible.empty:
                    row = eligible.iloc[-1]
                    q_time = int(row["time_msc"])
                    if 0 <= (timestamp_msc - q_time) <= max_age_ms:
                        bid_dec = Decimal(str(row["bid"]))
                        ask_dec = Decimal(str(row["ask"]))
                        if bid_dec.is_finite() and ask_dec.is_finite() and bid_dec > 0 and ask_dec > 0:
                            return Quote(
                                symbol=symbol,
                                time_msc=q_time,
                                bid=bid_dec,
                                ask=ask_dec,
                                cursor=json.dumps(
                                    {"time_msc": q_time, "bid": str(bid_dec), "ask": str(ask_dec)},
                                    sort_keys=True,
                                    separators=(",", ":"),
                                ),
                            )
        except Exception:
            pass

        if mt5 is not None and hasattr(mt5, "copy_ticks_range"):
            try:
                raw_ticks = mt5.copy_ticks_range(
                    symbol,
                    lookback_start,
                    ts_dt + timedelta(seconds=1),
                    self._mt5_const("COPY_TICKS_ALL", 0),
                )
            except Exception:
                raw_ticks = None
            if raw_ticks is not None and not hasattr(raw_ticks, "_mock_name"):
                best_tick: tuple[int, Decimal, Decimal] | None = None
                try:
                    iterable_ticks = list(raw_ticks)
                except Exception:
                    iterable_ticks = []
                for tk in iterable_ticks:
                    if isinstance(tk, dict):
                        tk_msc_raw = tk.get("time_msc")
                        tk_sec_raw = tk.get("time")
                        bid_raw = tk.get("bid")
                        ask_raw = tk.get("ask")
                    else:
                        tk_msc_raw = getattr(tk, "time_msc", None)
                        tk_sec_raw = getattr(tk, "time", None)
                        bid_raw = getattr(tk, "bid", None)
                        ask_raw = getattr(tk, "ask", None)
                        if tk_msc_raw is None and hasattr(tk, "__getitem__"):
                            try:
                                tk_msc_raw = tk["time_msc"]
                                bid_raw = tk["bid"]
                                ask_raw = tk["ask"]
                            except Exception:
                                pass
                    tk_msc = (
                        int(tk_msc_raw)
                        if self._is_real_number(tk_msc_raw) and int(tk_msc_raw) > 0
                        else (int(float(tk_sec_raw) * 1000) if self._is_real_number(tk_sec_raw) and int(tk_sec_raw) > 0 else None)
                    )
                    if tk_msc is None or tk_msc > timestamp_msc or (timestamp_msc - tk_msc) > max_age_ms:
                        continue
                    if not self._is_real_number(bid_raw) or not self._is_real_number(ask_raw):
                        continue
                    bid_dec = Decimal(str(bid_raw))
                    ask_dec = Decimal(str(ask_raw))
                    if not bid_dec.is_finite() or not ask_dec.is_finite() or bid_dec <= 0 or ask_dec <= 0:
                        continue
                    if best_tick is None or tk_msc >= best_tick[0]:
                        best_tick = (tk_msc, bid_dec, ask_dec)
                if best_tick is not None:
                    q_time, bid_dec, ask_dec = best_tick
                    return Quote(
                        symbol=symbol,
                        time_msc=q_time,
                        bid=bid_dec,
                        ask=ask_dec,
                        cursor=json.dumps(
                            {"time_msc": q_time, "bid": str(bid_dec), "ask": str(ask_dec)},
                            sort_keys=True,
                            separators=(",", ":"),
                        ),
                    )

        raise TradingUnavailableError(
            f"Historical quote for {symbol} is unavailable or stale at baseline boundary ({timestamp_msc})."
        )

    def _live_profit_to_account_currency(
        self,
        spec: SymbolSpec,
        acc_currency: str,
        timestamp_msc: int,
        pos_quote: Quote,
    ) -> Decimal:
        prof_ccy = str(spec.currency_profit or "USD").strip().upper()
        acc_ccy = str(acc_currency or "USD").strip().upper()
        cent_ccys = {"USC", "CENT", "CENTS", "EUC"}
        if prof_ccy == acc_ccy or (prof_ccy in cent_ccys and acc_ccy in cent_ccys):
            return Decimal("1")

        if prof_ccy == "USD":
            profit_to_usd = Decimal("1")
        elif prof_ccy in cent_ccys:
            profit_to_usd = Decimal("0.01")
        elif prof_ccy in ("JPY", "JPC") and str(spec.currency_base or "").strip().upper() == "USD" and pos_quote.ask > 0:
            profit_to_usd = Decimal("1") / pos_quote.ask
        else:
            conv_syms = self._conversion_symbols(prof_ccy)
            if not conv_syms:
                raise TradingUnavailableError(
                    f"Không tìm thấy cặp quy đổi lịch sử cho đồng tiền lợi nhuận {prof_ccy}."
                )
            converted: Decimal | None = None
            for c_sym in conv_syms:
                try:
                    cq = self._live_historical_quote(c_sym, timestamp_msc)
                except Exception:
                    continue
                c_up = c_sym.strip().upper()
                if c_up.startswith(prof_ccy) and cq.bid > 0:
                    converted = cq.bid
                    break
                if c_up.startswith("USD") and cq.ask > 0:
                    converted = Decimal("1") / cq.ask
                    break
            if converted is None or not converted.is_finite() or converted <= 0:
                raise TradingUnavailableError(
                    f"Không có báo giá lịch sử để quy đổi {prof_ccy} sang USD tại boundary ({timestamp_msc})."
                )
            profit_to_usd = converted

        if acc_ccy in cent_ccys:
            return profit_to_usd * Decimal("100")
        if acc_ccy == "USD":
            return profit_to_usd
        raise TradingUnavailableError(
            f"Đồng tiền tài khoản MT5 {acc_ccy} chưa hỗ trợ quy đổi baseline lịch sử."
        )

    def _reconstruct_live_equity_at(
        self,
        timestamp_msc: int,
        *,
        account: Any | None = None,
    ) -> tuple[Decimal, Decimal, int, str]:
        if account is None:
            _, acc_login, acc_ccy, current_balance, _ = self._authoritative_mt5_account()
        else:
            raw_bal = getattr(account, "balance", None)
            raw_eq = getattr(account, "equity", None)
            if not self._is_real_number(raw_bal) or not self._is_real_number(raw_eq):
                raise TradingUnavailableError("MT5 account balance/equity không hợp lệ.")
            current_balance = Decimal(str(raw_bal))
            raw_login = getattr(account, "login", 0)
            acc_login = int(raw_login) if self._is_real_number(raw_login) else 0
            raw_ccy = getattr(account, "currency", "USD")
            acc_ccy = str(raw_ccy).strip().upper() if isinstance(raw_ccy, str) and raw_ccy.strip() else "USD"

        if self._pending_close_reconcile:
            raise TradingUnavailableError(
                f"Đang chờ đối soát deal đóng MT5 cho ticket {sorted(self._pending_close_reconcile.keys())}; "
                "tạm khóa dựng baseline để tránh sai lệch lỗ đã chốt."
            )

        dt_from = datetime.fromtimestamp(timestamp_msc / 1000, timezone.utc) - timedelta(hours=24)
        dt_to = datetime.now(timezone.utc) + timedelta(hours=24)
        try:
            deals = mt5.history_deals_get(dt_from, dt_to) if mt5 is not None else None
        except Exception as exc:
            raise TradingUnavailableError(f"mt5.history_deals_get() lỗi khi dựng baseline Live: {exc}") from exc
        if deals is None or not isinstance(deals, (tuple, list)):
            raise TradingUnavailableError(
                "Không truy vấn được lịch sử deal MT5 (history_deals_get trả None); từ chối dùng current_equity làm baseline."
            )

        live_positions = mt5.positions_get() if mt5 is not None else None
        if live_positions is None or not isinstance(live_positions, (tuple, list)):
            raise TradingUnavailableError(
                "Không truy vấn được danh sách vị thế mở MT5 (positions_get trả None); từ chối dựng baseline Live."
            )

        deal_type_credit = self._mt5_const("DEAL_TYPE_CREDIT", 3)
        entry_in = self._mt5_const("DEAL_ENTRY_IN", 0)
        out_entries = {
            self._mt5_const("DEAL_ENTRY_OUT", 1),
            self._mt5_const("DEAL_ENTRY_INOUT", 2),
            self._mt5_const("DEAL_ENTRY_OUT_BY", 3),
        }

        post_boundary_balance_delta = Decimal("0")
        post_deals_by_pos: dict[int, list[Any]] = {}
        for d in deals:
            d_msc = self._extract_mt5_time_msc(d)
            if d_msc is None:
                raise TradingUnavailableError("Deal MT5 thiếu mốc thời gian hợp lệ khi dựng baseline Live.")
            if d_msc <= timestamp_msc:
                continue
            d_type = getattr(d, "type", None)
            if not (isinstance(d_type, int) and d_type == deal_type_credit):
                for attr in ("profit", "swap", "commission", "fee"):
                    val = getattr(d, attr, 0.0)
                    if val is not None:
                        if not self._is_real_number(val):
                            raise TradingUnavailableError(f"Trường deal.{attr} không hợp lệ khi dựng baseline Live.")
                        post_boundary_balance_delta += Decimal(str(val))
            pos_id_raw = getattr(d, "position_id", None)
            if self._is_real_number(pos_id_raw) and int(pos_id_raw) > 0:
                post_deals_by_pos.setdefault(int(pos_id_raw), []).append(d)

        historical_balance = current_balance - post_boundary_balance_delta

        active_at_boundary: list[PaperPosition] = []
        live_ticket_ids: set[int] = set()
        order_type_buy = self._mt5_const("ORDER_TYPE_BUY", 0)

        for lp in live_positions:
            ticket_raw = getattr(lp, "ticket", None)
            if not self._is_real_number(ticket_raw) or int(ticket_raw) <= 0:
                raise TradingUnavailableError("Vị thế mở MT5 thiếu ticket hợp lệ khi dựng baseline Live.")
            ticket_id = int(ticket_raw)
            live_ticket_ids.add(ticket_id)
            open_msc = self._extract_mt5_time_msc(lp)
            if open_msc is None:
                raise TradingUnavailableError(f"Vị thế mở MT5 #{ticket_id} thiếu time_msc khi dựng baseline Live.")
            if open_msc > timestamp_msc:
                continue

            vol_at_t = Decimal(str(lp.volume))
            for pd_item in post_deals_by_pos.get(ticket_id, ()):
                pd_entry = getattr(pd_item, "entry", None)
                pd_vol_raw = getattr(pd_item, "volume", 0.0)
                if not self._is_real_number(pd_vol_raw):
                    continue
                pd_vol = Decimal(str(pd_vol_raw))
                if pd_entry in out_entries:
                    vol_at_t += pd_vol
                elif pd_entry == entry_in:
                    vol_at_t -= pd_vol

            if vol_at_t <= Decimal("0"):
                continue
            lp_side: Side = "buy" if getattr(lp, "type", 0) == order_type_buy else "sell"
            active_at_boundary.append(
                PaperPosition(
                    position_id=str(ticket_id),
                    symbol=str(lp.symbol),
                    side=lp_side,
                    volume=vol_at_t,
                    entry_price=Decimal(str(lp.price_open)),
                    stop_loss=Decimal(str(getattr(lp, "sl", 0.0) or 0.0)),
                    take_profit=Decimal(str(getattr(lp, "tp", 0.0) or 0.0)),
                    opened_at_msc=open_msc,
                    margin_used=Decimal("0"),
                )
            )

        deal_type_buy = self._mt5_const("DEAL_TYPE_BUY", 0)
        for pos_id, p_after_deals in post_deals_by_pos.items():
            if pos_id in live_ticket_ids:
                continue
            has_post_close = any(getattr(d, "entry", None) in out_entries for d in p_after_deals)
            if not has_post_close:
                continue
            try:
                pos_deals = mt5.history_deals_get(position=pos_id) if mt5 is not None else None
            except Exception as exc:
                raise TradingUnavailableError(
                    f"Không truy vấn được lịch sử deal của vị thế #{pos_id} để dựng baseline Live: {exc}"
                ) from exc
            if pos_deals is None or not isinstance(pos_deals, (tuple, list)) or len(pos_deals) == 0:
                raise TradingUnavailableError(
                    f"Thiếu lịch sử deal đầy đủ của vị thế #{pos_id} đã đóng sau boundary; từ chối dựng baseline Live."
                )

            ordered_deals = sorted(
                pos_deals,
                key=lambda item: self._extract_mt5_time_msc(item) or 0,
            )
            vol_in = Decimal("0")
            vol_out = Decimal("0")
            weighted_entry_sum = Decimal("0")
            pos_sym: str | None = None
            pos_side: Side | None = None
            first_open_msc: int | None = None

            for idx_d, item in enumerate(ordered_deals):
                it_msc = self._extract_mt5_time_msc(item)
                if it_msc is None:
                    raise TradingUnavailableError(f"Deal của vị thế #{pos_id} thiếu time_msc hợp lệ.")
                if it_msc > timestamp_msc:
                    continue
                it_entry = getattr(item, "entry", None)
                is_in = (it_entry == entry_in) or (it_entry is None and idx_d == 0)
                is_out = it_entry in out_entries
                it_vol_raw = getattr(item, "volume", 0.0)
                it_px_raw = getattr(item, "price", 0.0)
                if not self._is_real_number(it_vol_raw) or float(it_vol_raw) <= 0:
                    continue
                it_vol = Decimal(str(it_vol_raw))
                if is_in:
                    if not self._is_real_number(it_px_raw) or float(it_px_raw) <= 0:
                        raise TradingUnavailableError(f"Deal mở của vị thế #{pos_id} thiếu giá khớp hợp lệ.")
                    vol_in += it_vol
                    weighted_entry_sum += it_vol * Decimal(str(it_px_raw))
                    if first_open_msc is None:
                        first_open_msc = it_msc
                    if pos_sym is None:
                        raw_s = getattr(item, "symbol", None)
                        pos_sym = str(raw_s).strip() if raw_s else None
                    if pos_side is None:
                        pos_side = "buy" if getattr(item, "type", 0) == deal_type_buy else "sell"
                elif is_out:
                    vol_out += it_vol

            vol_at_t = vol_in - vol_out
            if vol_at_t > Decimal("0") and first_open_msc is not None and first_open_msc <= timestamp_msc:
                if not pos_sym or pos_side is None or vol_in <= Decimal("0"):
                    raise TradingUnavailableError(f"Không xác định được thông tin vị thế #{pos_id} tại boundary.")
                avg_entry = weighted_entry_sum / vol_in
                active_at_boundary.append(
                    PaperPosition(
                        position_id=str(pos_id),
                        symbol=pos_sym,
                        side=pos_side,
                        volume=vol_at_t,
                        entry_price=avg_entry,
                        stop_loss=Decimal("0"),
                        take_profit=Decimal("0"),
                        opened_at_msc=first_open_msc,
                        margin_used=Decimal("0"),
                    )
                )

        floating_at_boundary = Decimal("0")
        if active_at_boundary:
            self._refresh_specs()
            for b_pos in active_at_boundary:
                spec = self._get_supported_spec(b_pos.symbol)
                b_quote = self._live_historical_quote(spec.symbol, timestamp_msc)
                profit_to_acc = self._live_profit_to_account_currency(
                    spec, acc_ccy, timestamp_msc, b_quote
                )
                mark_px = b_quote.bid if b_pos.side == "buy" else b_quote.ask
                px_diff = (mark_px - b_pos.entry_price) if b_pos.side == "buy" else (b_pos.entry_price - mark_px)
                floating_at_boundary += px_diff * b_pos.volume * spec.contract_size * profit_to_acc

        historical_equity = historical_balance + floating_at_boundary
        if not historical_equity.is_finite() or historical_equity <= Decimal("0"):
            raise TradingUnavailableError(
                f"Historical live baseline equity không hợp lệ ({historical_equity})."
            )
        return historical_equity, historical_balance, acc_login, acc_ccy

    def _maybe_capture_realtime_session_checkpoint(self, prev_tick_msc: int | None, quote_time_msc: int) -> None:
        if quote_time_msc <= 0 or mt5 is None:
            return
        start_dt, _, checkpoint_key = get_current_session_checkpoint(quote_time_msc)
        boundary_msc = int(start_dt.timestamp() * 1000)
        needs_boundary_check = (
            prev_tick_msc is not None
            and prev_tick_msc <= boundary_msc <= quote_time_msc
            and (quote_time_msc - boundary_msc) <= 15_000
        )
        last_s = self._last_live_equity_sample
        needs_sample = last_s is None or (quote_time_msc - int(last_s.get("time_msc", 0))) >= 1_000
        if not needs_boundary_check and not needs_sample:
            return
        try:
            account, acc_login, acc_ccy, cur_bal, cur_eq = self._authoritative_mt5_account()
        except Exception:
            return

        cap_id = (boundary_msc, acc_login)

        if needs_boundary_check and cap_id not in self._captured_checkpoint_keys:
            existing = self.store.get_live_session_checkpoint(boundary_msc, account_login=acc_login)
            if existing is not None:
                self._captured_checkpoint_keys.add(cap_id)
            else:
                saved_ok = False
                try:
                    rec_eq, rec_bal, _, _ = self._reconstruct_live_equity_at(boundary_msc, account=account)
                    self.store.save_live_session_checkpoint(
                        boundary_msc=boundary_msc,
                        checkpoint_key=checkpoint_key,
                        balance=rec_bal,
                        equity=rec_eq,
                        recorded_at_msc=quote_time_msc,
                        account_login=acc_login,
                        account_currency=acc_ccy,
                        source="realtime_reconstructed",
                    )
                    saved_ok = True
                except Exception:
                    pre = self._last_live_equity_sample
                    if (
                        pre is not None
                        and pre.get("login") == acc_login
                        and (boundary_msc - 15_000) <= int(pre.get("time_msc", -1)) <= boundary_msc
                        and not self._pending_close_reconcile
                    ):
                        dt_from = datetime.fromtimestamp(int(pre["time_msc"]) / 1000, timezone.utc) - timedelta(hours=24)
                        dt_to = datetime.now(timezone.utc) + timedelta(hours=24)
                        deals_chk = mt5.history_deals_get(dt_from, dt_to)
                        if isinstance(deals_chk, (tuple, list)):
                            has_mid_deal = any(
                                (self._extract_mt5_time_msc(d) or 0) > int(pre["time_msc"])
                                and (self._extract_mt5_time_msc(d) or 0) <= boundary_msc
                                for d in deals_chk
                            )
                            if not has_mid_deal:
                                self.store.save_live_session_checkpoint(
                                    boundary_msc=boundary_msc,
                                    checkpoint_key=checkpoint_key,
                                    balance=pre["balance"],
                                    equity=pre["equity"],
                                    recorded_at_msc=quote_time_msc,
                                    account_login=acc_login,
                                    account_currency=acc_ccy,
                                    source="realtime_pre_boundary",
                                )
                                saved_ok = True
                if saved_ok:
                    self._captured_checkpoint_keys.add(cap_id)

        last_s = self._last_live_equity_sample
        if (
            cur_eq > Decimal("0")
            and (last_s is None or quote_time_msc - int(last_s.get("time_msc", 0)) >= 1_000)
        ):
            self._last_live_equity_sample = {
                "time_msc": quote_time_msc,
                "login": acc_login,
                "currency": acc_ccy,
                "balance": cur_bal,
                "equity": cur_eq,
            }

    def current_equity(self, quote_override: Quote | None = None) -> Decimal:
        if mt5 is None:
            raise TradingUnavailableError("MetaTrader5 không khả dụng.")
        with self._lock:
            account = mt5.account_info()
        if account is None or not self._is_real_number(getattr(account, "equity", None)):
            raise TradingUnavailableError("Không đọc được equity tài khoản MT5.")
        return Decimal(str(account.equity))

    def equity_at(self, timestamp_msc: int) -> Decimal:
        if isinstance(timestamp_msc, bool) or not isinstance(timestamp_msc, int) or timestamp_msc < 0:
            raise TradingUnavailableError("Historical equity timestamp is invalid.")

        with self._lock:
            account, acc_login, acc_ccy, _, _ = self._authoritative_mt5_account()
            saved = self.store.get_live_session_checkpoint(timestamp_msc, account_login=acc_login)
            if saved is not None:
                return saved["equity"]

            hist_eq, hist_bal, _, _ = self._reconstruct_live_equity_at(
                timestamp_msc, account=account
            )
            start_dt, _, checkpoint_key = get_current_session_checkpoint(timestamp_msc)
            if int(start_dt.timestamp() * 1000) == timestamp_msc:
                try:
                    self.store.save_live_session_checkpoint(
                        boundary_msc=timestamp_msc,
                        checkpoint_key=checkpoint_key,
                        balance=hist_bal,
                        equity=hist_eq,
                        recorded_at_msc=int(time.time() * 1000),
                        account_login=acc_login,
                        account_currency=acc_ccy,
                        source="reconstructed",
                    )
                except Exception:
                    pass
            return hist_eq

    def live_account_snapshot(self) -> dict[str, Any]:
        if mt5 is None:
            return {"ok": False, "error": "MetaTrader5 không khả dụng", "balance": None, "equity": None, "currency": None}
        try:
            with self._lock:
                account = mt5.account_info()
        except Exception as exc:
            _note_data_error("mt5_account_info", exc)
            return {"ok": False, "error": f"mt5.account_info() lỗi: {exc}", "balance": None, "equity": None, "currency": None}
        if account is None:
            return {"ok": False, "error": "mt5.account_info() trả None", "balance": None, "equity": None, "currency": None}
        return {
            "ok": True,
            "error": None,
            "balance": float(account.balance),
            "equity": float(account.equity),
            "currency": str(getattr(account, "currency", "") or "").strip().upper() or None,
            "login": getattr(account, "login", None),
        }

    def account_summary(self) -> PaperAccountSummary:
        if mt5 is None:
            raise TradingUnavailableError("MetaTrader5 không khả dụng.")
        with self._lock:
            account = mt5.account_info()
        if account is None:
            raise TradingUnavailableError("Không đọc được thông tin tài khoản MT5.")
        balance = Decimal(str(account.balance))
        equity = Decimal(str(account.equity))
        margin = Decimal(str(account.margin))
        free_margin = Decimal(str(account.margin_free))
        leverage = Decimal(str(getattr(account, "leverage", 100)))
        return PaperAccountSummary(
            balance=balance,
            equity=equity,
            margin_used=margin,
            margin_available=free_margin,
            leverage=leverage,
        )

    def status(self) -> dict[str, Any]:
        snap = self.live_account_snapshot()
        live_ok = bool(snap.get("ok"))
        try:
            base = super().status()
        except TradingUnavailableError:
            base = {}
        base["trading_mode"] = "live" if live_ok else "blocked"
        base["live_ready"] = live_ok
        base["live_error"] = snap.get("error")
        base["data_errors"] = get_data_error_counts()
        base["pending_reconcile_tickets"] = sorted(self._pending_close_reconcile.keys())
        try:
            from .smc_risk import compute_open_portfolio_risk

            acc_ccy = str(snap.get("currency") or "USD").strip().upper()
            eq_raw = snap.get("equity")
            eq_usd: float | None = float(eq_raw) if eq_raw is not None else None
            if eq_usd is not None and acc_ccy in ("USC", "CENT", "CENTS", "EUC"):
                eq_usd = eq_usd / 100.0
            base["open_risk"] = compute_open_portfolio_risk(
                self.store.get_open_positions(),
                equity_usd=eq_usd,
                account_currency=acc_ccy,
                spec_resolver=self._get_supported_spec,
            )
        except Exception:
            pass
        if live_ok and mt5 is not None:
            with self._lock:
                account = mt5.account_info()
            if account is not None:
                base["account_login"] = account.login
                base["account_company"] = account.company
                base["account_currency"] = getattr(account, "currency", "USD")
                base["account_leverage"] = account.leverage
                base["account_equity"] = float(account.equity)
                base["account_balance"] = float(account.balance)
        return base

    def set_bypass_daily_loss(self, bypass: bool, reset_capital: bool = True) -> None:
        with self._lock:
            self.bypass_daily_loss = bool(bypass)

    def _get_filling_mode(self, symbol: str) -> int:
        if mt5 is None:
            return 1
        info = mt5.symbol_info(symbol)
        if info is None:
            return self._mt5_const("ORDER_FILLING_IOC", 1)
        raw_modes = getattr(info, "filling_mode", 0)
        modes = raw_modes if isinstance(raw_modes, int) else 0
        if modes & 2:
            return self._mt5_const("ORDER_FILLING_IOC", 1)
        elif modes & 1:
            return self._mt5_const("ORDER_FILLING_FOK", 0)
        elif modes & 4:
            return self._mt5_const("ORDER_FILLING_RETURN", 2)
        return self._mt5_const("ORDER_FILLING_IOC", 1)

    FLOW_DAILY_STOP_R = _CFG_FLOW_DAILY_STOP_R

    @staticmethod
    def _equivalent_origins(origin: str, symbol: str) -> set[str]:
        from .configs import core_slot_matching_origins

        s1 = set(core_slot_matching_origins(symbol, 1))
        if origin in s1:
            return s1
        s2 = set(core_slot_matching_origins(symbol, 2))
        if origin in s2:
            return s2
        return {origin}

    def _read_isolated_paper_guard_stats_readonly(
        self,
        *,
        symbol: str,
        origin: str,
        equiv_origins: set[str],
        day_start_msc: int,
        btc_cd_since_msc: int | None,
        side: Side,
    ) -> tuple[Decimal, int | None]:
        raw_db = getattr(self.store, "db_path", None)
        if raw_db is None or str(raw_db) == ":memory:":
            return Decimal("0"), None
        live_db_path = Path(raw_db).resolve()
        data_dir = live_db_path.parent
        if not data_dir.exists():
            return Decimal("0"), None

        import sqlite3
        from .configs import core_slot_flow_id, core_slot_matching_origins
        from .flow_storage_identity import resolve_flow_db_path

        cand_paths: list[Path] = []
        if origin == "flow_BOSS":
            boss_db = (data_dir / "boss_paper.db").resolve()
            if boss_db.exists() and boss_db != live_db_path:
                cand_paths.append(boss_db)
        else:
            s1_origs = set(core_slot_matching_origins(symbol, 1))
            s2_origs = set(core_slot_matching_origins(symbol, 2))
            flow_ids: set[str] = set()
            for eq in equiv_origins:
                eq_low = str(eq or "").strip().lower()
                if eq_low in s1_origs:
                    flow_ids.add(core_slot_flow_id(symbol, 1).upper())
                elif eq_low in s2_origs:
                    flow_ids.add(core_slot_flow_id(symbol, 2).upper())
                elif eq_low.startswith("auto_") and len(eq_low) >= 7:
                    flow_ids.add(eq_low[5:].upper())
            eff_cfgs = self.effective_config_snapshot.configs if self.effective_config_snapshot is not None else None
            seen_p: set[Path] = set()
            for fid in sorted(flow_ids):
                try:
                    p = resolve_flow_db_path(symbol, fid, data_dir, effective_configs=eff_cfgs)
                except Exception:
                    p = None
                if p is not None and p.exists():
                    rp = p.resolve()
                    if rp != live_db_path and rp not in seen_p:
                        seen_p.add(rp)
                        cand_paths.append(rp)

        if not cand_paths:
            return Decimal("0"), None

        sym_cf = symbol.strip().casefold()
        min_since_msc = min(day_start_msc, btc_cd_since_msc) if btc_cd_since_msc is not None else day_start_msc
        total_iso_r = Decimal("0")
        latest_btc_sl_msc: int | None = None

        for iso_db in cand_paths:
            conn: sqlite3.Connection | None = None
            try:
                uri = f"file:{iso_db.as_posix()}?mode=ro"
                conn = sqlite3.connect(uri, uri=True, timeout=1.5)
                conn.row_factory = sqlite3.Row
                tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
                if "closed_trades" not in tables:
                    continue
                owners: dict[str, str] = {}
                if "paper_position_owners" in tables:
                    for r in conn.execute("SELECT position_id, origin FROM paper_position_owners").fetchall():
                        owners[str(r["position_id"])] = str(r["origin"] or "").strip().lower()
                init_risks: dict[str, Decimal] = {}
                partial_done_map: dict[str, bool] = {}
                if "paper_position_lifecycle" in tables:
                    lc_cols = {
                        str(c[1])
                        for c in conn.execute("PRAGMA table_info(paper_position_lifecycle)").fetchall()
                    }
                    sel_lc = "SELECT position_id, initial_risk" + (
                        ", partial_tp_done" if "partial_tp_done" in lc_cols else ""
                    ) + " FROM paper_position_lifecycle"
                    for r in conn.execute(sel_lc).fetchall():
                        pid_lc = str(r["position_id"])
                        if r["initial_risk"]:
                            try:
                                ir = Decimal(str(r["initial_risk"]))
                                if ir.is_finite() and ir > Decimal("0"):
                                    init_risks[pid_lc] = ir
                            except Exception:
                                pass
                        if "partial_tp_done" in lc_cols and r["partial_tp_done"]:
                            partial_done_map[pid_lc] = True
                close_notes_map: dict[str, str] = {}
                if "paper_trade_close_notes" in tables:
                    for r in conn.execute("SELECT position_id, close_note FROM paper_trade_close_notes").fetchall():
                        if r["close_note"]:
                            close_notes_map[str(r["position_id"])] = str(r["close_note"])
                acct_one_r = Decimal("0")
                acct_ccy = "USD"
                if "paper_account" in tables:
                    pa_cols = {
                        str(c[1])
                        for c in conn.execute("PRAGMA table_info(paper_account)").fetchall()
                    }
                    sel_pa = "SELECT balance" + (", currency" if "currency" in pa_cols else "") + " FROM paper_account WHERE id = 1"
                    acc_row = conn.execute(sel_pa).fetchone()
                    if acc_row is not None and acc_row["balance"] is not None:
                        try:
                            bal = Decimal(str(acc_row["balance"]))
                            if "currency" in pa_cols and acc_row["currency"]:
                                acct_ccy = str(acc_row["currency"]).strip().upper()
                            elif bal >= Decimal("500"):
                                acct_ccy = "USC"
                            bal_usd = (bal / Decimal("100")) if acct_ccy in CENT_ACCOUNT_CURRENCIES else bal
                            if bal_usd.is_finite() and bal_usd > Decimal("0"):
                                acct_one_r = bal_usd * TRADE_RISK_FRACTION
                        except Exception:
                            acct_one_r = Decimal("0")

                rows = conn.execute(
                    "SELECT * FROM closed_trades WHERE closed_at_msc >= ? ORDER BY closed_at_msc DESC",
                    (int(min_since_msc),),
                ).fetchall()
                for r in rows:
                    if str(r["symbol"] or "").strip().casefold() != sym_cf:
                        continue
                    pid = str(r["position_id"] or "")
                    if owners.get(pid) == "manual":
                        continue
                    try:
                        rk = set(r.keys())
                        cl_msc = int(r["closed_at_msc"] or 0)
                        ent_dec = Decimal(str(r["entry_price"] or "0"))
                        sl_dec = Decimal(str(r["stop_loss"] or "0"))
                        ex_dec = Decimal(str(r["exit_price"] or "0"))
                        vol_dec = Decimal(str(r["volume"] or "0")) if "volume" in rk else Decimal("0")
                        if not all(d.is_finite() for d in (ent_dec, sl_dec, ex_dec, vol_dec)):
                            continue
                        raw_pnl_ccy = r["pnl_currency"] if "pnl_currency" in rk else None
                        pnl_usd, _, _ = normalize_closed_trade_pnl(
                            r["realized_pnl"] or "0",
                            pnl_currency=raw_pnl_ccy,
                            symbol=str(r["symbol"] or ""),
                            entry_price=ent_dec,
                            exit_price=ex_dec,
                            volume=vol_dec,
                            is_isolated_paper=True,
                            account_currency_hint=acct_ccy,
                        )
                        if not pnl_usd.is_finite():
                            continue
                    except Exception:
                        continue
                    r_side = str(r["side"] or "").strip().lower()
                    rsn_low = str(r["reason"] or "").strip().lower()
                    outcome = classify_close_outcome(
                        rsn_low,
                        pnl_usd,
                        side=r_side,
                        entry_price=ent_dec,
                        stop_loss=sl_dec,
                        symbol=str(r["symbol"] or ""),
                        exit_price=ex_dec,
                        partial_tp_done=partial_done_map.get(pid, False),
                        close_note=close_notes_map.get(pid),
                    )

                    if (
                        btc_cd_since_msc is not None
                        and cl_msc >= btc_cd_since_msc
                        and r_side == side
                        and outcome == "stop_loss"
                    ):
                        if latest_btc_sl_msc is None or cl_msc > latest_btc_sl_msc:
                            latest_btc_sl_msc = cl_msc

                    if cl_msc >= day_start_msc:
                        ir_dec = init_risks.get(pid)
                        if ir_dec is None and ent_dec > Decimal("0") and sl_dec > Decimal("0"):
                            if (r_side == "buy" and sl_dec < ent_dec) or (r_side == "sell" and sl_dec > ent_dec):
                                ir_dec = abs(ent_dec - sl_dec)
                        if ir_dec is not None and ir_dec > Decimal("0") and ent_dec > Decimal("0") and ex_dec > Decimal("0") and not partial_done_map.get(pid, False):
                            diff_dec = (ex_dec - ent_dec) if r_side == "buy" else (ent_dec - ex_dec)
                            delta_r = diff_dec / ir_dec
                            if delta_r.is_finite():
                                total_iso_r += delta_r
                        elif acct_one_r > Decimal("0"):
                            delta_r = pnl_usd / acct_one_r
                            if delta_r.is_finite():
                                total_iso_r += delta_r
            except Exception:
                continue
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
        return total_iso_r, latest_btc_sl_msc

    def _enforce_live_portfolio_guard(
        self,
        *,
        symbol: str,
        side: Side,
        origin: str,
        now_ref_msc: int,
        risk_equity: Decimal,
    ) -> None:
        if origin == "manual":
            return
        sym_cf = symbol.strip().casefold()
        sym_up = symbol.strip().upper()
        is_multi_pillar = any(
            k in sym_up for k in ("XAU", "GOLD", "BTC", "USTEC", "NAS100", "USOIL", "WTI")
        )
        equiv_origins = self._equivalent_origins(origin, symbol)

        live_open = mt5.positions_get() if mt5 is not None else ()
        if live_open is None:
            last_err = mt5.last_error() if hasattr(mt5, "last_error") else None
            raise PaperTradingError(
                f"Không truy vấn được danh sách vị thế MT5 (last_error={last_err}); tạm chặn mở lệnh Auto để an toàn."
            )
        if isinstance(live_open, (tuple, list)):
            sym_open = [
                lp for lp in live_open
                if str(getattr(lp, "symbol", "")).strip().casefold() == sym_cf
            ]
            if any(self._position_origin(lp) in equiv_origins for lp in sym_open):
                raise PaperTradingError(
                    f"Luồng {origin} đã có vị thế đang mở cho {symbol} trên MT5."
                )

        day_start_msc = (now_ref_msc // 86_400_000) * 86_400_000
        btc_cd_hours = 0.0
        btc_cd_since_msc: int | None = None
        if "BTC" in sym_up:
            from app.configs.strategy_constants import BTC_SAME_SIDE_SL_COOLDOWN_HOURS

            btc_cd_hours = float(BTC_SAME_SIDE_SL_COOLDOWN_HOURS)
            if btc_cd_hours > 0:
                btc_cd_since_msc = max(0, int(now_ref_msc) - int(btc_cd_hours * 3_600_000))

        iso_today_r, iso_btc_sl_msc = (
            self._read_isolated_paper_guard_stats_readonly(
                symbol=symbol,
                origin=origin,
                equiv_origins=equiv_origins,
                day_start_msc=day_start_msc,
                btc_cd_since_msc=btc_cd_since_msc,
                side=side,
            )
            if (is_multi_pillar or btc_cd_since_msc is not None)
            else (Decimal("0"), None)
        )

        if is_multi_pillar:
            today_flow_pnl = Decimal("0")
            for t in self.store.get_history_closed_since(day_start_msc):
                if t.position.symbol.strip().casefold() != sym_cf:
                    continue
                t_orig = self._safe_position_origin(t.position.position_id, None)
                if t_orig not in equiv_origins:
                    continue
                today_flow_pnl += t.realized_pnl
            one_r_usd = risk_equity * TRADE_RISK_FRACTION
            iso_loss_carry_r = min(Decimal("0"), iso_today_r)
            if one_r_usd > Decimal("0"):
                live_today_r = today_flow_pnl / one_r_usd
                eff_today_r = live_today_r + iso_loss_carry_r
                if today_flow_pnl <= (self.FLOW_DAILY_STOP_R * one_r_usd) or eff_today_r <= self.FLOW_DAILY_STOP_R:
                    raise PaperTradingError(
                        f"🛡️ Ngắt mạch ngày luồng {origin} ({symbol}): Lỗ đã chốt hôm nay ({today_flow_pnl:.2f} USD, {eff_today_r:.2f}R) "
                        f"chạm ngưỡng {self.FLOW_DAILY_STOP_R}R."
                    )

        if btc_cd_since_msc is not None:
            for t in self.store.get_history_closed_since(btc_cd_since_msc):
                if t.position.symbol.strip().casefold() != sym_cf:
                    continue
                if t.position.side != side:
                    continue
                t_orig = self._safe_position_origin(t.position.position_id, None)
                if t_orig not in equiv_origins:
                    continue
                t_outcome = classify_close_outcome(
                    t.reason,
                    t.realized_pnl,
                    side=t.position.side,
                    entry_price=t.position.entry_price,
                    stop_loss=t.position.stop_loss,
                    symbol=t.position.symbol,
                    exit_price=t.exit_price,
                )
                if t_outcome == "stop_loss":
                    elapsed_min = max(0, (int(now_ref_msc) - int(t.closed_at_msc)) // 60_000)
                    raise PaperTradingError(
                        f"🛡️ Cooldown {btc_cd_hours:g}h cùng chiều BTC ({origin}): "
                        f"Luồng {t_orig} vừa dính SL chiều {side.upper()} ({elapsed_min}p trước); "
                        f"tạm khóa mở mới {side.upper()} cho luồng này."
                    )
            if iso_btc_sl_msc is not None:
                elapsed_min = max(0, (int(now_ref_msc) - int(iso_btc_sl_msc)) // 60_000)
                raise PaperTradingError(
                    f"🛡️ Cooldown {btc_cd_hours:g}h cùng chiều BTC ({origin}): "
                    f"Luồng {origin} vừa dính SL Paper chiều {side.upper()} ({elapsed_min}p trước khi chuyển mode); "
                    f"tạm khóa mở mới {side.upper()} cho luồng này."
                )

    def open_position_with_risk(
        self,
        symbol: str,
        side: Side,
        stop_loss: Decimal,
        take_profit: Decimal,
        origin: str = "auto_smc",
        risk_fraction: Decimal | None = None,
    ) -> PaperPosition:
        with self._lock:
            self.initialize()
            spec = self._get_supported_spec(symbol)
            quote = self._require_fresh_quote(symbol)

            snapped_sl = _snap_price(stop_loss, spec)
            snapped_tp = _snap_price(take_profit, spec)
            price = quote.ask if side == "buy" else quote.bid
            entry = _snap_price(price, spec)
            if not snapped_tp.is_finite() or snapped_tp <= Decimal("0"):
                raise PaperTradingError("Take Profit phải lớn hơn 0.")
            if (side == "buy" and snapped_tp <= entry) or (side == "sell" and snapped_tp >= entry):
                raise PaperTradingError("Take Profit phải nằm đúng phía bảo vệ so với giá khớp.")

            equity = self.current_equity()
            acc_currency = self._account_currency()

            risk_equity = equity
            if acc_currency in ("USC", "CENT", "CENTS", "EUC"):
                risk_equity = equity / Decimal("100")

            now_ref_msc = int(quote.time_msc) if getattr(quote, "time_msc", 0) else int(time.time() * 1000)
            self._enforce_live_portfolio_guard(
                symbol=symbol,
                side=side,
                origin=origin,
                now_ref_msc=now_ref_msc,
                risk_equity=risk_equity,
            )

            profit_to_usd: Decimal | None = Decimal("1.0")
            prof_ccy = str(spec.currency_profit or "USD").strip().upper()
            if prof_ccy not in ("USD", "USC", "CENT", "CENTS", "EUC"):
                profit_to_usd = None
                try:
                    profit_to_usd = self._currency_to_usd(prof_ccy, quote.time_msc, live=True)
                except Exception:
                    profit_to_usd = None
                if profit_to_usd is None:
                    if prof_ccy in ("JPY", "JPC") or "JPY" in symbol.upper():
                        if str(spec.currency_base or "").strip().upper() == "USD" and quote.ask > 0:
                            profit_to_usd = Decimal("1") / quote.ask
                        else:
                            uj_q = self.market_data.get_latest_quote("USDJPYc") or self.market_data.get_latest_quote("USDJPY")
                            if uj_q is not None and uj_q.ask > 0:
                                profit_to_usd = Decimal("1") / uj_q.ask
                    elif hasattr(self.market_data, "_currency_to_usd"):
                        profit_to_usd = self.market_data._currency_to_usd(spec.currency_profit, quote.time_msc)
                if profit_to_usd is None or not profit_to_usd.is_finite() or profit_to_usd <= Decimal("0"):
                    raise TradingUnavailableError(f"Không thể quy đổi đồng tiền lợi nhuận {prof_ccy} sang USD.")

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
                side=side,
                entry=entry,
                stop_loss=snapped_sl,
                equity=risk_equity,
                risk_fraction=eff_risk_frac,
                spec=spec,
                profit_to_usd=profit_to_usd,
            )

            return self._send_mt5_market_order(
                symbol=symbol,
                side=side,
                volume=volume,
                entry=entry,
                snapped_sl=snapped_sl,
                snapped_tp=snapped_tp,
                origin=origin,
                now_msc_override=now_ref_msc,
            )

    def _send_mt5_market_order(
        self,
        *,
        symbol: str,
        side: Side,
        volume: Decimal,
        entry: Decimal,
        snapped_sl: Decimal,
        snapped_tp: Decimal,
        origin: str,
        now_msc_override: int | None = None,
    ) -> PaperPosition:
        order_type = getattr(mt5, "ORDER_TYPE_BUY", 0) if side == "buy" else getattr(mt5, "ORDER_TYPE_SELL", 1)
        filling = self._get_filling_mode(symbol)
        request = {
            "action": getattr(mt5, "TRADE_ACTION_DEAL", 1),
            "symbol": symbol,
            "volume": float(volume),
            "type": order_type,
            "price": float(entry),
            "sl": float(snapped_sl),
            "tp": float(snapped_tp),
            "deviation": 20,
            "magic": 0 if origin == "manual" else self.magic,
            "comment": f"SMC_{origin}",
            "type_time": getattr(mt5, "ORDER_TIME_GTC", 0),
            "type_filling": filling,
        }

        from .paper_store import _is_supported_position_origin

        if not _is_supported_position_origin(origin):
            logger.error("❌ [LIVE MT5] Từ chối gửi lệnh trước order_send vì origin không hợp lệ: %r", origin)
            raise PaperTradingError(f"Origin không hợp lệ cho vị thế Live: {origin!r}")

        logger.info(
            "🚀 [LIVE MT5] Gửi lệnh THẬT vào sàn Exness: %s %s, Lot=%s, Entry=%s, SL=%s, TP=%s",
            side.upper(),
            symbol,
            volume,
            entry,
            snapped_sl,
            snapped_tp,
        )

        done_code = getattr(mt5, "TRADE_RETCODE_DONE", 10009)
        done_partial_code = getattr(mt5, "TRADE_RETCODE_DONE_PARTIAL", 10010)
        accepted_codes = {done_code, done_partial_code}
        transient_codes = {10004, 10020}
        result = None
        for attempt in range(3):
            result = mt5.order_send(request)
            self._cached_live_pos_burst = None
            retcode = getattr(result, "retcode", -1) if result is not None else -1
            if retcode in accepted_codes:
                break
            if retcode not in transient_codes or attempt == 2:
                break
            time.sleep(0.05)
            tick_fn = getattr(mt5, "symbol_info_tick", None)
            if callable(tick_fn):
                try:
                    fresh_tick = tick_fn(symbol)
                    if fresh_tick is not None:
                        px = getattr(fresh_tick, "ask" if side == "buy" else "bid", None)
                        if isinstance(px, (int, float)) and px > 0:
                            old_px = Decimal(str(request["price"]))
                            new_px = Decimal(str(px))
                            delta_px = new_px - old_px
                            spec_retry = self._get_supported_spec(symbol)
                            new_entry_snap = _snap_price(new_px, spec_retry)
                            cand_sl = (
                                _snap_price(Decimal(str(request["sl"])) + delta_px, spec_retry)
                                if request.get("sl")
                                else Decimal("0")
                            )
                            cand_tp = (
                                _snap_price(Decimal(str(request["tp"])) + delta_px, spec_retry)
                                if request.get("tp")
                                else Decimal("0")
                            )
                            sl_ok = (not request.get("sl")) or (
                                cand_sl > Decimal("0")
                                and (cand_sl < new_entry_snap if side == "buy" else cand_sl > new_entry_snap)
                            )
                            tp_ok = (not request.get("tp")) or (
                                cand_tp > Decimal("0")
                                and (cand_tp > new_entry_snap if side == "buy" else cand_tp < new_entry_snap)
                            )
                            if sl_ok and tp_ok:
                                request["price"] = float(new_entry_snap)
                                if request.get("sl"):
                                    request["sl"] = float(cand_sl)
                                if request.get("tp"):
                                    request["tp"] = float(cand_tp)
                except Exception:
                    pass
        if result is None or getattr(result, "retcode", -1) not in accepted_codes:
            retcode = getattr(result, "retcode", -1) if result else -1
            comment = getattr(result, "comment", "Unknown MT5 error") if result else "mt5.order_send trả về None"
            logger.error("❌ [LIVE MT5] Gửi lệnh thất bại: Retcode=%s, Lỗi: %s", retcode, comment)
            raise PaperTradingError(f"Gửi lệnh MT5 thất bại: {comment} (mã {retcode})")

        ticket = int(result.order)
        raw_res_vol = getattr(result, "volume", None)
        filled_volume = (
            self._clean_volume(raw_res_vol)
            if isinstance(raw_res_vol, (int, float, Decimal)) and float(raw_res_vol) > 0
            else volume
        )
        fill_price = Decimal(str(result.price)) if getattr(result, "price", None) else entry
        effective_sl = Decimal(str(request["sl"])) if request.get("sl") else snapped_sl
        effective_tp = Decimal(str(request["tp"])) if request.get("tp") else snapped_tp
        now_msc = int(now_msc_override) if (now_msc_override is not None and now_msc_override > 0) else int(time.time() * 1000)

        position = PaperPosition(
            position_id=str(ticket),
            symbol=symbol,
            side=side,
            volume=filled_volume,
            entry_price=fill_price,
            stop_loss=effective_sl,
            take_profit=effective_tp,
            opened_at_msc=now_msc,
            margin_used=Decimal("0"),
        )

        try:
            self.store.upsert_live_position(position, origin=origin)
        except Exception as store_err:
            logger.warning("Không thể lưu vị thế Live vào SQLite: %s", store_err)

        init_risk = abs(fill_price - effective_sl) if effective_sl > Decimal("0") else None
        if init_risk is not None:
            try:
                self.store.save_position_lifecycle(str(ticket), initial_risk=init_risk)
            except Exception:
                pass
        self._tracked_positions[ticket] = {
            "position": position,
            "be_done": False,
            "origin": origin,
            "initial_risk": init_risk,
            "tp_extensions": 0,
            "partial_tp_done": False,
            "defensive_locked": False,
        }

        logger.info("✅ [LIVE MT5] Khớp lệnh thật thành công! Ticket #%s, Giá: %s", ticket, fill_price)
        if origin != "manual":
            notify_position_opened(self.settings, position, origin=origin)
        return position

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
            self.initialize()
            spec = self._get_supported_spec(symbol)
            quote = self._require_fresh_quote(spec.symbol)
            cleaned_vol = self._clean_volume(volume)
            if not cleaned_vol.is_finite() or cleaned_vol <= Decimal("0"):
                raise PaperTradingError("Khối lượng lệnh phải lớn hơn 0.")
            if spec.volume_min > Decimal("0") and cleaned_vol < spec.volume_min:
                raise PaperTradingError(f"Khối lượng {cleaned_vol} nhỏ hơn mức tối thiểu {spec.volume_min}.")
            if spec.volume_max > Decimal("0") and cleaned_vol > spec.volume_max:
                raise PaperTradingError(f"Khối lượng {cleaned_vol} vượt quá mức tối đa {spec.volume_max}.")
            if spec.volume_step > Decimal("0"):
                base_v = spec.volume_min if spec.volume_min > Decimal("0") else Decimal("0")
                rem_step = ((cleaned_vol - base_v) % spec.volume_step).copy_abs()
                if rem_step > Decimal("1e-9") and (spec.volume_step - rem_step).copy_abs() > Decimal("1e-9"):
                    raise PaperTradingError(f"Khối lượng {cleaned_vol} không khớp bước nhảy {spec.volume_step}.")
            price = quote.ask if side == "buy" else quote.bid
            entry = _snap_price(price, spec)
            if stop_loss is not None and take_profit is not None:
                snapped_sl = _snap_price(stop_loss, spec)
                snapped_tp = _snap_price(take_profit, spec)
            else:
                from .paper_api import _default_manual_sl_tp
                def_sl, def_tp = _default_manual_sl_tp(side, entry, spec)
                snapped_sl = _snap_price(stop_loss, spec) if stop_loss is not None else def_sl
                snapped_tp = _snap_price(take_profit, spec) if take_profit is not None else def_tp
            if not snapped_sl.is_finite() or not snapped_tp.is_finite() or snapped_sl <= Decimal("0") or snapped_tp <= Decimal("0"):
                raise PaperTradingError("Stop Loss và Take Profit phải lớn hơn 0.")
            if side == "buy" and not (snapped_sl < entry < snapped_tp):
                raise PaperTradingError("Stop Loss và Take Profit phải nằm đúng phía bảo vệ của lệnh BUY.")
            if side == "sell" and not (snapped_tp < entry < snapped_sl):
                raise PaperTradingError("Stop Loss và Take Profit phải nằm đúng phía bảo vệ của lệnh SELL.")
            return self._send_mt5_market_order(
                symbol=spec.symbol,
                side=side,
                volume=cleaned_vol,
                entry=entry,
                snapped_sl=snapped_sl,
                snapped_tp=snapped_tp,
                origin=origin,
            )

    def open_positions(self) -> list[dict[str, Any]]:
        self.sync_positions_with_mt5(min_interval_sec=1.5)
        rows = super().open_positions()
        if mt5 is None:
            return rows
        try:
            with self._lock:
                raw_positions = mt5.positions_get() or ()
            mt5_map = {int(p.ticket): p for p in raw_positions}
        except Exception:
            mt5_map = {}
        acc_ccy = self._account_currency() if mt5_map else "USD"
        is_cent = acc_ccy in ("USC", "CENT", "CENTS", "EUC")
        for row in rows:
            pid = str(row.get("position_id", ""))
            if pid.isdigit() and int(pid) in mt5_map:
                mp = mt5_map[int(pid)]
                if hasattr(mp, "profit") and mp.profit is not None:
                    raw_p = Decimal(str(mp.profit))
                    pnl_usd = (raw_p / Decimal("100")) if is_cent else raw_p
                    row["unrealized_pnl"] = f"{pnl_usd:.2f}"
                    row["quote_error"] = None
                row["origin"] = self._position_origin(mp)
        return rows

    def pending_orders(self) -> list[dict[str, Any]]:
        if mt5 is None:
            return []
        with self._lock:
            try:
                raw_orders = mt5.orders_get() or ()
            except Exception:
                return []
            type_names = {
                2: ("buy", "BUY LIMIT"),
                3: ("sell", "SELL LIMIT"),
                4: ("buy", "BUY STOP"),
                5: ("sell", "SELL STOP"),
                6: ("buy", "BUY STOP LIMIT"),
                7: ("sell", "SELL STOP LIMIT"),
            }
            result: list[dict[str, Any]] = []
            for o in raw_orders:
                otype = int(getattr(o, "type", -1))
                side, type_label = type_names.get(otype, ("buy" if otype % 2 == 0 else "sell", f"ORDER #{otype}"))
                vol = getattr(o, "volume_current", None) or getattr(o, "volume_initial", 0.0)
                origin = self._position_origin(o)
                result.append(
                    {
                        "order_id": str(o.ticket),
                        "symbol": str(o.symbol),
                        "side": side,
                        "order_type": type_label,
                        "volume": str(Decimal(str(vol))),
                        "price_open": str(Decimal(str(getattr(o, "price_open", 0.0)))),
                        "stop_loss": str(Decimal(str(getattr(o, "sl", 0.0)))),
                        "take_profit": str(Decimal(str(getattr(o, "tp", 0.0)))),
                        "origin": origin,
                        "opened_at_msc": int(getattr(o, "time_setup_msc", 0) or (int(getattr(o, "time_setup", 0)) * 1000)),
                    }
                )
            return result

    def cancel_pending_order(self, order_id: str) -> dict[str, Any]:
        if mt5 is None:
            raise PaperTradingError("MetaTrader5 không khả dụng.")
        with self._lock:
            if isinstance(order_id, (bool, float)):
                raise PaperTradingError(f"Mã lệnh chờ không hợp lệ: {order_id!r}")
            try:
                ticket = int(order_id)
            except (TypeError, ValueError) as exc:
                raise PaperTradingError(f"Mã lệnh chờ không hợp lệ: {order_id!r}") from exc
            if ticket <= 0:
                raise PaperTradingError(f"Mã lệnh chờ không hợp lệ: {order_id!r}")
            orders = mt5.orders_get(ticket=ticket) if hasattr(mt5, "orders_get") else None
            symbol = str(orders[0].symbol) if orders else ""
            req: dict[str, Any] = {
                "action": getattr(mt5, "TRADE_ACTION_REMOVE", 8),
                "order": ticket,
            }
            if symbol:
                req["symbol"] = symbol
            res = mt5.order_send(req)
            self._cached_live_pos_burst = None
            if res is None or getattr(res, "retcode", -1) != getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                err = getattr(res, "comment", "Không thể hủy lệnh chờ MT5") if res else "order_send trả về None"
                raise PaperTradingError(f"Không thể hủy lệnh chờ #{ticket}: {err}")
            logger.info("🗑️ [LIVE MT5] Đã hủy lệnh chờ #%s (%s) thành công!", ticket, symbol)
            return {"ok": True, "order_id": str(ticket), "symbol": symbol}

    def close_position(
        self,
        position_id: str,
        *,
        close_note: str | None = None,
        close_meta: dict[str, Any] | None = None,
    ) -> PaperTrade:
        with self._lock:
            if isinstance(position_id, (bool, float)):
                raise PaperTradingError(f"Mã vị thế không hợp lệ: {position_id!r}")
            try:
                ticket = int(position_id)
            except (TypeError, ValueError) as exc:
                raise PaperTradingError(f"Mã vị thế không hợp lệ: {position_id!r}") from exc
            if ticket <= 0:
                raise PaperTradingError(f"Mã vị thế không hợp lệ: {position_id!r}")
            if mt5 is None:
                raise PaperTradingError("MetaTrader5 không khả dụng.")

            eff_note = str(close_note or (close_meta or {}).get("close_note") or "").strip() or None
            eff_src = str((close_meta or {}).get("close_source") or "").strip() or None

            positions = mt5.positions_get(ticket=ticket)
            if positions is None:
                last_err = mt5.last_error() if hasattr(mt5, "last_error") else None
                raise PaperTradingError(
                    f"Không truy vấn được vị thế #{ticket} trên MT5 (last_error={last_err}); chưa thể xác nhận trạng thái đóng."
                )
            if not positions:
                deals = mt5.history_deals_get(position=ticket)
                if self._has_closing_deal(deals):
                    open_in_db = {p.position_id: p for p in self.store.get_open_positions()}
                    pos = open_in_db.get(str(ticket))
                    if pos is None and ticket in self._tracked_positions:
                        pos = self._tracked_positions[ticket]["position"]

                    if pos is not None:
                        self._pending_close_reconcile.pop(ticket, None)
                        exit_price, realized_pnl, closed_at_msc, reason, total_vol = self._summarize_closed_deals(deals, pos)
                        from dataclasses import replace as _dc_replace

                        recorded_pos = _dc_replace(pos, volume=total_vol) if total_vol > pos.volume else pos
                        trade = PaperTrade(
                            position=recorded_pos,
                            exit_price=exit_price,
                            closed_at_msc=closed_at_msc,
                            reason=reason,
                            realized_pnl=realized_pnl,
                        )
                        tracked_meta = self._tracked_positions.get(ticket) or {}
                        closed_origin = self._safe_position_origin(str(ticket), tracked_meta.get("origin"))
                        res_note, res_meta = self._resolve_live_runner_close_meta(
                            ticket,
                            deals,
                            reason,
                            realized_pnl,
                            tracked_meta,
                            explicit_note=eff_note,
                            explicit_meta=close_meta,
                        )
                        if str(ticket) in open_in_db:
                            self._store_live_closed_position(
                                str(ticket),
                                trade,
                                close_note=res_note,
                                close_meta=res_meta,
                            )
                        elif res_note and hasattr(self.store, "save_close_note"):
                            self.store.save_close_note(
                                str(ticket),
                                close_note=res_note,
                                close_source=eff_src or (res_meta or {}).get("close_source") or "manual",
                                close_reason_code=(res_meta or {}).get("close_reason_code"),
                                ai_score=(res_meta or {}).get("ai_score"),
                                review_id=(res_meta or {}).get("review_id"),
                                model=(res_meta or {}).get("model"),
                                closed_at_msc=closed_at_msc,
                            )
                        self._tracked_positions.pop(ticket, None)
                        self._sltp_guard_attempts.pop(ticket, None)
                        self._be_attempts.pop(ticket, None)
                        self._tp_ext_attempts.pop(ticket, None)
                        extra_notify_kw: dict[str, Any] = {}
                        if res_note:
                            extra_notify_kw["close_note"] = res_note
                        if eff_src:
                            extra_notify_kw["close_source"] = eff_src
                        notify_position_closed(
                            self.settings,
                            trade,
                            origin=closed_origin,
                            **extra_notify_kw,
                        )
                        try:
                            export_trade_history_md(self.store)
                        except Exception:
                            pass
                        logger.info("🛡️ [LIVE MT5] Vị thế #%s đã đóng trước đó trên MT5 -> Đã đồng bộ đóng thành công!", ticket)
                        return trade

                closed = self.store.get_history()
                for c in closed:
                    if c.position.position_id == str(ticket):
                        if eff_note and hasattr(self.store, "save_close_note"):
                            self.store.save_close_note(
                                str(ticket),
                                close_note=eff_note,
                                close_source=eff_src or "manual",
                                close_reason_code=(close_meta or {}).get("close_reason_code"),
                                ai_score=(close_meta or {}).get("ai_score"),
                                review_id=(close_meta or {}).get("review_id"),
                                model=(close_meta or {}).get("model"),
                                closed_at_msc=c.closed_at_msc,
                            )
                        return c

                open_in_db = {p.position_id: p for p in self.store.get_open_positions()}
                if str(ticket) in open_in_db:
                    self._mark_pending_close_reconcile(ticket, open_in_db[str(ticket)].symbol, deals)
                    raise PaperTradingError(
                        f"Vị thế #{ticket} không còn trên MT5 nhưng chưa có đủ lịch sử deal để xác nhận PnL "
                        "(reconcile_required); chưa ghi nhận đóng, sẽ tự đối soát ở lần đồng bộ MT5 kế tiếp."
                    )

                raise PositionNotFoundError(f"Không tìm thấy vị thế Live #{ticket}")

            p = positions[0]
            order_type = (
                getattr(mt5, "ORDER_TYPE_SELL", 1)
                if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0)
                else getattr(mt5, "ORDER_TYPE_BUY", 0)
            )
            quote = self.market_data.get_latest_quote(p.symbol)
            if quote is not None:
                price = quote.bid if order_type == getattr(mt5, "ORDER_TYPE_SELL", 1) else quote.ask
            else:
                curr_px = getattr(p, "price_current", p.price_open)
                price = Decimal(str(curr_px))

            mt5_comment = "AGY AI Close Live" if eff_src == "agy_ai" else "Manual Close Live"
            req = {
                "action": getattr(mt5, "TRADE_ACTION_DEAL", 1),
                "position": ticket,
                "symbol": p.symbol,
                "volume": float(p.volume),
                "type": order_type,
                "price": float(price),
                "deviation": 20,
                "magic": getattr(p, "magic", self.magic) or self.magic,
                "comment": mt5_comment,
                "type_time": getattr(mt5, "ORDER_TIME_GTC", 0),
                "type_filling": self._get_filling_mode(p.symbol),
            }

            res = mt5.order_send(req)
            self._cached_live_pos_burst = None
            done_code = getattr(mt5, "TRADE_RETCODE_DONE", 10009)
            done_partial_code = getattr(mt5, "TRADE_RETCODE_DONE_PARTIAL", 10010)
            close_ret = getattr(res, "retcode", -1) if res is not None else -1
            if res is None or close_ret != done_code:
                if close_ret == done_partial_code:
                    filled_close_vol = getattr(res, "volume", None)
                    if self._is_real_number(filled_close_vol) and float(filled_close_vol) > 0:
                        rem_close_vol = self._clean_volume(
                            max(Decimal("0"), self._clean_volume(p.volume) - self._clean_volume(filled_close_vol))
                        )
                        if rem_close_vol > Decimal("0"):
                            open_db_now = {item.position_id: item for item in self.store.get_open_positions()}
                            cur_open_pos = open_db_now.get(str(ticket))
                            if cur_open_pos is not None:
                                from dataclasses import replace as _dc_replace

                                upd_rem_pos = _dc_replace(cur_open_pos, volume=rem_close_vol)
                                keep_orig = (
                                    self._safe_position_origin(str(ticket), self._position_origin(p)) or "manual"
                                )
                                try:
                                    self.store.upsert_live_position(upd_rem_pos, origin=keep_orig)
                                except Exception:
                                    pass
                                if ticket in self._tracked_positions:
                                    self._tracked_positions[ticket]["position"] = upd_rem_pos
                err = getattr(res, "comment", "Lỗi gửi lệnh đóng MT5") if res else "order_send trả về None"
                raise PaperTradingError(f"Không thể đóng vị thế #{ticket} trên MT5: {err}")

            now_msc = int(time.time() * 1000)
            open_in_db = {item.position_id: item for item in self.store.get_open_positions()}
            pos_obj = open_in_db.get(str(ticket)) or PaperPosition(
                position_id=str(ticket),
                symbol=p.symbol,
                side="buy" if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0) else "sell",
                volume=self._clean_volume(p.volume),
                entry_price=self._snap_for_symbol(p.symbol, Decimal(str(p.price_open))),
                stop_loss=Decimal(str(p.sl)),
                take_profit=Decimal(str(p.tp)),
                opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_msc,
                margin_used=Decimal("0"),
            )
            deals = mt5.history_deals_get(position=ticket)
            if not self._has_closing_deal(deals):
                time.sleep(0.05)
                deals = mt5.history_deals_get(position=ticket)
            if not self._has_closing_deal(deals):
                self._mark_pending_close_reconcile(ticket, p.symbol, deals)
                raise PaperTradingError(
                    f"Đã gửi lệnh đóng #{ticket} trên MT5 nhưng lịch sử deal chưa đồng bộ kịp "
                    "(reconcile_required); sẽ tự đối soát PnL thật ở nhịp đồng bộ kế tiếp."
                )
            self._pending_close_reconcile.pop(ticket, None)
            exit_price, realized_pnl, _, _, total_vol = self._summarize_closed_deals(deals, pos_obj)
            from dataclasses import replace as _dc_replace

            recorded_pos = _dc_replace(pos_obj, volume=total_vol) if total_vol > pos_obj.volume else pos_obj
            trade = PaperTrade(
                position=recorded_pos,
                exit_price=exit_price,
                closed_at_msc=now_msc,
                reason="manual",
                realized_pnl=realized_pnl,
            )
            tracked_meta = self._tracked_positions.get(ticket) or {}
            closed_origin = self._safe_position_origin(str(ticket), tracked_meta.get("origin") or self._position_origin(p))
            db_saved = True
            try:
                if str(ticket) not in open_in_db:
                    self.store.upsert_live_position(
                        pos_obj,
                        origin=closed_origin or "manual",
                    )
                self._store_live_closed_position(
                    str(ticket),
                    trade,
                    close_note=eff_note,
                    close_meta=close_meta,
                )
            except Exception as close_err:
                db_saved = False
                logger.error("Không thể lưu vị thế #%s đã đóng vào SQLite: %s", ticket, close_err)
            if db_saved:
                self._tracked_positions.pop(ticket, None)
                self._sltp_guard_attempts.pop(ticket, None)
                self._be_attempts.pop(ticket, None)
                self._tp_ext_attempts.pop(ticket, None)
                extra_notify_kw2: dict[str, Any] = {}
                if eff_note:
                    extra_notify_kw2["close_note"] = eff_note
                if eff_src:
                    extra_notify_kw2["close_source"] = eff_src
                notify_position_closed(
                    self.settings,
                    trade,
                    origin=closed_origin,
                    **extra_notify_kw2,
                )
                try:
                    export_trade_history_md(self.store)
                except Exception:
                    pass
            return trade

    def _safe_position_origin(self, pos_id: str, fallback: str | None = None) -> str | None:
        if fallback:
            return fallback
        try:
            return self.store.get_position_origin(pos_id)
        except Exception:
            return None

    def process_tick(self, quote: Quote) -> None:
        with self._lock:
            self._quotes[quote.symbol.casefold()] = quote
            if mt5 is None or not self._initialized:
                return

            now_mono = time.monotonic()
            q_msc = int(getattr(quote, "time_msc", 0) or 0)
            prev_tick_msc = self._last_live_tick_msc
            if q_msc > 0:
                if prev_tick_msc is None or q_msc >= prev_tick_msc:
                    self._last_live_tick_msc = q_msc
                    try:
                        self._maybe_capture_realtime_session_checkpoint(prev_tick_msc, q_msc)
                    except Exception:
                        pass
            burst = self._cached_live_pos_burst
            if (
                burst is not None
                and not hasattr(mt5.positions_get, "return_value")
                and (now_mono - burst[0]) < 0.45
                and q_msc > 0
                and 0 < (q_msc - burst[1]) < 400
            ):
                live_positions = burst[2]
            else:
                live_positions = mt5.positions_get()
                if live_positions is not None and q_msc > 0:
                    self._cached_live_pos_burst = (now_mono, q_msc, live_positions)
            if live_positions is None:
                return

            live_tickets = {int(p.ticket): p for p in live_positions}

            for ticket, p in live_tickets.items():
                self._pending_close_reconcile.pop(ticket, None)
                if p.symbol.casefold() != quote.symbol.casefold():
                    continue

                origin = self._position_origin(p)
                side: Side = "buy" if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0) else "sell"
                entry = self._snap_for_symbol(p.symbol, Decimal(str(p.price_open)))
                raw_sl = Decimal(str(p.sl))
                raw_tp = Decimal(str(p.tp))
                current_sl = self._snap_for_symbol(p.symbol, raw_sl) if raw_sl > Decimal("0") else Decimal("0")
                current_tp = self._snap_for_symbol(p.symbol, raw_tp) if raw_tp > Decimal("0") else Decimal("0")
                current_price = quote.bid if side == "buy" else quote.ask

                auto_sl = False
                auto_tp = False
                if current_sl <= Decimal("0") or current_tp <= Decimal("0"):
                    current_sl, current_tp, auto_sl, auto_tp = self._ensure_position_sl_tp_on_mt5(
                        p, side, quote=quote
                    )
                    if current_sl > Decimal("0"):
                        current_sl = self._snap_for_symbol(p.symbol, current_sl)
                    if current_tp > Decimal("0"):
                        current_tp = self._snap_for_symbol(p.symbol, current_tp)

                pos_snapshot = PaperPosition(
                    position_id=str(ticket),
                    symbol=p.symbol,
                    side=side,
                    volume=self._clean_volume(p.volume),
                    entry_price=entry,
                    stop_loss=current_sl,
                    take_profit=current_tp,
                    opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else int(time.time() * 1000),
                    margin_used=Decimal("0"),
                )

                is_new_ticket = ticket not in self._tracked_positions
                if is_new_ticket:
                    self._tracked_positions[ticket] = self._hydrate_tracked_meta(
                        ticket, side, entry, current_sl, origin, pos_snapshot
                    )
                    try:
                        is_new_db = self.store.upsert_live_position(pos_snapshot, origin=origin)
                        if is_new_db and self._initial_sync_done and origin != "manual":
                            notify_position_opened(self.settings, pos_snapshot, origin=origin)
                    except Exception as sync_exc:
                        logger.debug("Không thể lưu nhanh vị thế #%s: %s", ticket, sync_exc)
                elif auto_sl or auto_tp:
                    self._tracked_positions[ticket]["position"] = pos_snapshot
                    if self._tracked_positions[ticket].get("initial_risk") is None:
                        self._tracked_positions[ticket]["initial_risk"] = self._initial_risk_if_protective(
                            side, entry, current_sl
                        )
                    try:
                        self.store.upsert_live_position(pos_snapshot, origin=origin)
                    except Exception as sync_err:
                        _note_data_error("sqlite_upsert_live_position", f"#{ticket}: {sync_err}")
                else:
                    prev_pos = self._tracked_positions[ticket].get("position")
                    if prev_pos is not None and (
                        prev_pos.stop_loss != current_sl or prev_pos.take_profit != current_tp
                    ):
                        old_sl_val, old_tp_val = prev_pos.stop_loss, prev_pos.take_profit
                        self._tracked_positions[ticket]["position"] = pos_snapshot
                        try:
                            self.store.upsert_live_position(pos_snapshot, origin=origin)
                        except Exception as sync_err:
                            _note_data_error("sqlite_upsert_live_position", f"#{ticket}: {sync_err}")
                        if origin != "manual" or bool(getattr(self.settings, "protect_manual_positions", False)):
                            notify_sltp_modified(
                                self.settings,
                                pos_snapshot,
                                old_sl=old_sl_val,
                                old_tp=old_tp_val,
                                origin=origin,
                            )

                if auto_sl or auto_tp:
                    notify_auto_sltp_attached(
                        self.settings, pos_snapshot, auto_sl=auto_sl, auto_tp=auto_tp
                    )

                if origin == "manual" and not bool(getattr(self.settings, "protect_manual_positions", False)):
                    continue

                if current_sl > Decimal("0"):
                    from .configs import get_risk_profile

                    sym_up = p.symbol.strip().upper()
                    if any(
                        c in sym_up
                        for c in ("BTC", "ETH", "XAU", "GOLD", "JPY", "EUR", "GBP", "AUD", "NZD", "USD", "USTEC", "NAS100", "USOIL", "WTI")
                    ):
                        be_offset = Decimal(str(get_risk_profile(sym_up).be_offset))
                    else:
                        spec = self._get_supported_spec(p.symbol)
                        be_offset = max(spec.tick_size * Decimal("20"), Decimal("0.00020"))

                    triggered, new_sl = check_break_even_trigger(
                        side=side,
                        entry=entry,
                        stop_loss=current_sl,
                        current_price=current_price,
                        offset=be_offset,
                    )
                    be_reason_note: str | None = None
                    if not triggered and origin != "manual":
                        prev_meta_shield = self._tracked_positions.get(ticket, {})
                        shield_ok, shield_sl, shield_event = liquidity_context.check_pre_news_shield(
                            symbol=p.symbol,
                            side=side,
                            entry=entry,
                            current_sl=current_sl,
                            current_price=current_price,
                            initial_risk=prev_meta_shield.get("initial_risk"),
                            be_offset=be_offset,
                            at_time=datetime.fromtimestamp(quote.time_msc / 1000, timezone.utc),
                        )
                        if shield_ok and shield_sl is not None:
                            triggered = True
                            new_sl = shield_sl
                            be_reason_note = f"Khóa Hòa vốn sớm trước giờ ra tin ({shield_event})"

                    if triggered and new_sl is not None:
                        now_be_msc = q_msc if q_msc > 0 else int(time.time() * 1000)
                        last_be_try = self._be_attempts.get(ticket)
                        if last_be_try is None or (now_be_msc - last_be_try) >= 10_000:
                            self._be_attempts[ticket] = now_be_msc
                            new_sl = self._snap_for_symbol(p.symbol, new_sl)
                            if current_sl > Decimal("0"):
                                new_sl = max(current_sl, new_sl) if side == "buy" else min(current_sl, new_sl)
                            be_side_valid = (new_sl < current_price) if side == "buy" else (new_sl > current_price)
                            if not be_side_valid or new_sl == current_sl:
                                req_modify = None
                                res_mod = None
                            else:
                                req_modify = {
                                    "action": getattr(mt5, "TRADE_ACTION_SLTP", 6),
                                    "position": ticket,
                                    "symbol": p.symbol,
                                    "sl": float(new_sl),
                                    "tp": float(current_tp),
                                }
                                res_mod = mt5.order_send(req_modify)
                                self._cached_live_pos_burst = None
                            if req_modify is None:
                                pass
                            elif res_mod and getattr(res_mod, "retcode", -1) == getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                                self._be_attempts.pop(ticket, None)
                                logger.info("🛡️ [LIVE MT5] Đã dời SL về hòa vốn cho Ticket #%s: SL mới = %s", ticket, new_sl)
                                current_sl = new_sl
                                pos_obj = PaperPosition(
                                    position_id=str(ticket),
                                    symbol=p.symbol,
                                    side=side,
                                    volume=self._clean_volume(p.volume),
                                    entry_price=entry,
                                    stop_loss=new_sl,
                                    take_profit=current_tp,
                                    opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_be_msc,
                                    margin_used=Decimal("0"),
                                )
                                notify_break_even_triggered(
                                    self.settings, pos_obj, new_sl, reason_note=be_reason_note, origin=origin
                                )
                                try:
                                    self.store.update_position_stop_loss(str(ticket), new_sl)
                                except Exception as sl_err:
                                    logger.warning("Không thể cập nhật SL mới vào SQLite: %s", sl_err)
                                prev_meta = self._tracked_positions.get(ticket, {})
                                merged_meta = dict(prev_meta)
                                merged_meta.update(
                                    {
                                        "position": pos_obj,
                                        "be_done": True,
                                        "origin": origin,
                                        "initial_risk": prev_meta.get("initial_risk"),
                                        "tp_extensions": int(prev_meta.get("tp_extensions", 0) or 0),
                                    }
                                )
                                self._tracked_positions[ticket] = merged_meta
                            else:
                                self._log_order_send_failure("Dời SL về hòa vốn", ticket, p.symbol, res_mod, req_modify)

                tracked_meta = self._tracked_positions.get(ticket, {})
                ext_count = int(tracked_meta.get("tp_extensions", 0) or 0)
                if current_tp > Decimal("0") and ext_count < MAX_TP_EXTENSIONS:
                    tp_span = (current_tp - entry) if side == "buy" else (entry - current_tp)
                    favorable = (current_price - entry) if side == "buy" else (entry - current_price)
                    if tp_span > Decimal("0") and favorable >= tp_span * NEAR_TP_TRIGGER_FRACTION:
                        now_msc = q_msc if q_msc > 0 else int(time.time() * 1000)
                        last_tp_ext = self._tp_ext_attempts.get(ticket)
                        if last_tp_ext is None or (now_msc - last_tp_ext) >= 10_000:
                            frame_15m = self._get_cached_15m_frame(p.symbol, origin=origin, ref_time_msc=q_msc)
                            ref_utc = pd.to_datetime(q_msc, unit="ms", utc=True) if q_msc > 0 else None
                            try:
                                opp_levels = self._opposing_htf_levels(
                                    p.symbol, side, htf_frame=frame_15m, at_utc=ref_utc
                                )
                            except TypeError:
                                opp_levels = self._opposing_htf_levels(p.symbol, side, htf_frame=frame_15m)
                            cur_vol = self._clean_volume(p.volume)

                            def _partial_volume_spec(sym: str = p.symbol) -> tuple[Decimal, Decimal]:
                                try:
                                    spec_part = self._get_supported_spec(sym)
                                    return spec_part.volume_min, spec_part.volume_step
                                except Exception as exc:
                                    _note_data_error("partial_volume_spec", f"{sym}: {exc}")
                                    return Decimal("0"), Decimal("0")

                            decision = decide_near_tp_action(
                                side=side,
                                entry=entry,
                                current_sl=current_sl,
                                current_tp=current_tp,
                                current_price=current_price,
                                frame_15m=frame_15m,
                                extension_count=ext_count,
                                initial_risk=tracked_meta.get("initial_risk"),
                                opposing_levels=opp_levels,
                                partial_done=bool(tracked_meta.get("partial_tp_done", False)),
                                defensive_locked=bool(tracked_meta.get("defensive_locked", False)),
                                current_volume=cur_vol,
                                volume_spec_provider=_partial_volume_spec,
                            )
                            self._tp_ext_attempts[ticket] = now_msc
                            if decision.action == ACTION_EXTEND and decision.new_sl is not None and decision.new_tp is not None:
                                ext_sl, ext_tp, ext_note = decision.new_sl, decision.new_tp, decision.note
                                part_vol = Decimal("0")
                                rem_vol = cur_vol
                                did_partial = False

                                if decision.wants_partial:
                                    part_vol, rem_vol = decision.partial_volume, decision.remaining_volume
                                    if part_vol > Decimal("0"):
                                        close_type = (
                                            self._mt5_const("ORDER_TYPE_SELL", 1)
                                            if side == "buy"
                                            else self._mt5_const("ORDER_TYPE_BUY", 0)
                                        )
                                        req_part = {
                                            "action": self._mt5_const("TRADE_ACTION_DEAL", 1),
                                            "position": ticket,
                                            "symbol": p.symbol,
                                            "volume": float(part_vol),
                                            "type": close_type,
                                            "price": float(current_price),
                                            "deviation": 20,
                                            "magic": self.magic,
                                            "comment": "SMC_partial_tp1",
                                            "type_time": self._mt5_const("ORDER_TIME_GTC", 0),
                                            "type_filling": self._get_filling_mode(p.symbol),
                                        }
                                        res_part = mt5.order_send(req_part)
                                        self._cached_live_pos_burst = None
                                        accepted_part_codes = {
                                            self._mt5_const("TRADE_RETCODE_DONE", 10009),
                                            self._mt5_const("TRADE_RETCODE_DONE_PARTIAL", 10010),
                                        }
                                        if res_part and getattr(res_part, "retcode", -1) in accepted_part_codes:
                                            raw_filled_part = getattr(res_part, "volume", None)
                                            actual_part_vol = (
                                                min(cur_vol, self._clean_volume(raw_filled_part))
                                                if self._is_real_number(raw_filled_part) and float(raw_filled_part) > 0
                                                else part_vol
                                            )
                                            part_vol = actual_part_vol
                                            rem_vol = self._clean_volume(max(Decimal("0"), cur_vol - actual_part_vol))
                                            did_partial = True
                                            tracked_meta["partial_tp_done"] = True
                                            part_pos = PaperPosition(
                                                position_id=str(ticket),
                                                symbol=p.symbol,
                                                side=side,
                                                volume=rem_vol,
                                                entry_price=entry,
                                                stop_loss=current_sl,
                                                take_profit=current_tp,
                                                opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_msc,
                                                margin_used=Decimal("0"),
                                            )
                                            if ticket in self._tracked_positions:
                                                self._tracked_positions[ticket]["partial_tp_done"] = True
                                                if rem_vol > Decimal("0"):
                                                    self._tracked_positions[ticket]["position"] = part_pos
                                            try:
                                                self.store.save_position_lifecycle(str(ticket), partial_tp_done=True)
                                            except Exception:
                                                pass
                                            if rem_vol > Decimal("0"):
                                                try:
                                                    self.store.upsert_live_position(
                                                        part_pos,
                                                        origin=origin,
                                                    )
                                                except Exception as part_db_err:
                                                    logger.warning("Không thể lưu volume sau partial vào SQLite: %s", part_db_err)
                                            ext_sl, ext_tp, ext_note = decision.extension_levels(True)
                                            logger.info(
                                                "💰 [LIVE MT5] Đã chốt lời từng phần 50%% (%s lot, giữ %s lot) cho Ticket #%s (%s) tại ~%s",
                                                part_vol, rem_vol, ticket, p.symbol, current_price,
                                            )
                                        else:
                                            self._log_order_send_failure("Chốt lời từng phần 50%", ticket, p.symbol, res_part, req_part)

                                if did_partial and rem_vol <= Decimal("0"):
                                    continue
                                snapped_ext_sl = self._snap_for_symbol(p.symbol, ext_sl)
                                if current_sl > Decimal("0"):
                                    snapped_ext_sl = (
                                        max(current_sl, snapped_ext_sl)
                                        if side == "buy"
                                        else min(current_sl, snapped_ext_sl)
                                    )
                                if (side == "buy" and snapped_ext_sl >= current_price) or (
                                    side == "sell" and snapped_ext_sl <= current_price
                                ):
                                    snapped_ext_sl = current_sl
                                snapped_ext_tp = self._snap_for_symbol(p.symbol, ext_tp)
                                req_ext = {
                                    "action": self._mt5_const("TRADE_ACTION_SLTP", 6),
                                    "position": ticket,
                                    "symbol": p.symbol,
                                    "sl": float(snapped_ext_sl),
                                    "tp": float(snapped_ext_tp),
                                }
                                res_ext = mt5.order_send(req_ext)
                                self._cached_live_pos_burst = None
                                if res_ext and getattr(res_ext, "retcode", -1) == self._mt5_const("TRADE_RETCODE_DONE", 10009):
                                    old_tp_val = current_tp
                                    current_sl = snapped_ext_sl
                                    current_tp = snapped_ext_tp
                                    eff_vol = rem_vol if did_partial else cur_vol
                                    logger.info(
                                        "🚀 [LIVE MT5] Đã nới TP & khóa lãi SL theo Momentum cho Ticket #%s (%s): TP %s -> %s, SL -> %s (%s)",
                                        ticket, p.symbol, old_tp_val, snapped_ext_tp, snapped_ext_sl, ext_note,
                                    )
                                    pos_ext = PaperPosition(
                                        position_id=str(ticket),
                                        symbol=p.symbol,
                                        side=side,
                                        volume=eff_vol,
                                        entry_price=entry,
                                        stop_loss=snapped_ext_sl,
                                        take_profit=snapped_ext_tp,
                                        opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_msc,
                                        margin_used=Decimal("0"),
                                    )
                                    try:
                                        if did_partial:
                                            self.store.upsert_live_position(pos_ext, origin=origin)
                                        else:
                                            self.store.update_position_protection(
                                                str(ticket), snapped_ext_sl, snapped_ext_tp
                                            )
                                    except Exception as prot_err:
                                        logger.warning("Không thể lưu SL/TP mới vào SQLite: %s", prot_err)
                                    self._tracked_positions[ticket] = {
                                        **tracked_meta,
                                        "position": pos_ext,
                                        "be_done": True,
                                        "origin": origin,
                                        "initial_risk": tracked_meta.get("initial_risk"),
                                        "tp_extensions": ext_count + 1,
                                        "partial_tp_done": bool(tracked_meta.get("partial_tp_done", False) or did_partial),
                                    }
                                    try:
                                        self.store.save_position_lifecycle(
                                            str(ticket),
                                            tp_extensions=ext_count + 1,
                                            partial_tp_done=bool(tracked_meta.get("partial_tp_done", False) or did_partial),
                                        )
                                    except Exception:
                                        pass
                                    notify_tp_extended(
                                        self.settings,
                                        pos_ext,
                                        old_tp=old_tp_val,
                                        new_tp=snapped_ext_tp,
                                        new_sl=snapped_ext_sl,
                                        step_note=ext_note,
                                        partial_closed_vol=part_vol if did_partial else None,
                                        remaining_vol=eff_vol if did_partial else None,
                                        origin=origin,
                                    )
                                else:
                                    self._log_order_send_failure("Nới TP & khóa lãi SL", ticket, p.symbol, res_ext, req_ext)
                            elif decision.action == ACTION_DEFENSIVE_LOCK:
                                def_sl, def_note = decision.new_sl, decision.note
                                if def_sl is not None:
                                    snapped_def_sl = self._snap_for_symbol(p.symbol, def_sl)
                                    if current_sl > Decimal("0"):
                                        snapped_def_sl = (
                                            max(current_sl, snapped_def_sl)
                                            if side == "buy"
                                            else min(current_sl, snapped_def_sl)
                                        )
                                    def_side_valid = (
                                        (snapped_def_sl < current_price)
                                        if side == "buy"
                                        else (snapped_def_sl > current_price)
                                    )
                                    if not def_side_valid or snapped_def_sl == current_sl:
                                        req_def = None
                                        res_def = None
                                    else:
                                        req_def = {
                                            "action": getattr(mt5, "TRADE_ACTION_SLTP", 6),
                                            "position": ticket,
                                            "symbol": p.symbol,
                                            "sl": float(snapped_def_sl),
                                            "tp": float(current_tp),
                                        }
                                        res_def = mt5.order_send(req_def)
                                        self._cached_live_pos_burst = None
                                    if req_def is None:
                                        pass
                                    elif res_def and getattr(res_def, "retcode", -1) == getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                                        current_sl = snapped_def_sl
                                        logger.info(
                                            "🛡️ [LIVE MT5] %s cho Ticket #%s (%s): SL -> %s (giữ TP=%s)",
                                            def_note, ticket, p.symbol, snapped_def_sl, current_tp,
                                        )
                                        pos_def = PaperPosition(
                                            position_id=str(ticket),
                                            symbol=p.symbol,
                                            side=side,
                                            volume=self._clean_volume(p.volume),
                                            entry_price=entry,
                                            stop_loss=snapped_def_sl,
                                            take_profit=current_tp,
                                            opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_msc,
                                            margin_used=Decimal("0"),
                                        )
                                        try:
                                            self.store.update_position_stop_loss(str(ticket), snapped_def_sl)
                                        except Exception as def_err:
                                            logger.warning("Không thể lưu SL khóa lãi phòng thủ vào SQLite: %s", def_err)
                                        self._tracked_positions[ticket] = {
                                            **tracked_meta,
                                            "position": pos_def,
                                            "be_done": True,
                                            "origin": origin,
                                            "defensive_locked": True,
                                        }
                                        try:
                                            self.store.save_position_lifecycle(str(ticket), defensive_locked=True)
                                        except Exception:
                                            pass
                                        notify_defensive_profit_lock(
                                            self.settings,
                                            pos_def,
                                            new_sl=snapped_def_sl,
                                            note=def_note,
                                            origin=origin,
                                        )
                                    else:
                                        self._log_order_send_failure("Khóa lãi phòng thủ", ticket, p.symbol, res_def, req_def)

            closed_tickets = [t for t in list(self._tracked_positions) if t not in live_tickets]
            if closed_tickets:
                open_in_db = {p.position_id: p for p in self.store.get_open_positions()}
                for ticket in closed_tickets:
                    tracked = self._tracked_positions.get(ticket)
                    if tracked is None:
                        self._tracked_positions.pop(ticket, None)
                        continue
                    pos = open_in_db.get(str(ticket)) or tracked["position"]

                    deals = mt5.history_deals_get(position=ticket) if mt5 is not None else None
                    if not self._has_closing_deal(deals):
                        self._mark_pending_close_reconcile(ticket, pos.symbol, deals)
                        continue

                    exit_price, realized_pnl, closed_at_msc, reason, total_vol = (
                        self._summarize_closed_deals(deals, pos)
                    )
                    from dataclasses import replace as _dc_replace

                    recorded_pos = _dc_replace(pos, volume=total_vol) if total_vol > pos.volume else pos
                    trade = PaperTrade(
                        position=recorded_pos,
                        exit_price=exit_price,
                        closed_at_msc=closed_at_msc,
                        reason=reason,
                        realized_pnl=realized_pnl,
                    )
                    closed_origin = self._safe_position_origin(str(ticket), tracked.get("origin"))
                    auto_note, auto_meta = self._resolve_live_runner_close_meta(
                        ticket,
                        deals,
                        reason,
                        realized_pnl,
                        tracked,
                    )
                    try:
                        if str(ticket) in open_in_db:
                            self._store_live_closed_position(
                                str(ticket),
                                trade,
                                close_note=auto_note,
                                close_meta=auto_meta,
                            )
                    except Exception as close_err:
                        logger.error("Không thể lưu vị thế #%s đã đóng vào SQLite: %s", ticket, close_err)
                        continue

                    self._tracked_positions.pop(ticket, None)
                    self._sltp_guard_attempts.pop(ticket, None)
                    self._be_attempts.pop(ticket, None)
                    self._tp_ext_attempts.pop(ticket, None)
                    self._pending_close_reconcile.pop(ticket, None)
                    logger.info(
                        "🏁 [LIVE MT5] Vị thế #%s đã đóng! Exit: %s, PnL: %s USD, Lý do: %s",
                        ticket,
                        exit_price,
                        realized_pnl,
                        reason,
                    )
                    tick_notify_kw: dict[str, Any] = {}
                    if auto_note:
                        tick_notify_kw["close_note"] = auto_note
                    notify_position_closed(self.settings, trade, origin=closed_origin, **tick_notify_kw)
                    try:
                        export_trade_history_md(self.store)
                    except Exception:
                        pass
