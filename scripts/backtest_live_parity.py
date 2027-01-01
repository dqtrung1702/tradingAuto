
from __future__ import annotations

import argparse
import bisect
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from portfolio_replay import format_replay_report, replay_portfolio
from app.config import get_settings
from app.configs import (
    BE_TRIGGER_RR,
    BUILDER_VERSION,
    CENT_ACCOUNT_CURRENCIES,
    EFFECTIVE_BUFFER_CAP_ATR,
    L1_ALLOW_SFP_WITHOUT_MSS,
    L1_DISCOUNT_PULLBACK_CAP,
    L1_EXPIRE_RUNAWAY_ATR,
    L1_MAX_CHASE_ATR,
    L1_MAX_MSS_BODY_ATR,
    L1_MAX_PRIOR_TOUCHES,
    L1_POI_STACK_SIZE,
    L1_REJECT_DEEP_MITIGATED,
    L1_RETEST_BREATHING_ATR,
    L1_SFP_NEAR_POI_ATR,
    LIVE_SFP_TRIGGER,
    LIVE_SYMBOLS,
    MAX_OPPOSING_RR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    MIN_OPPOSING_RR,
    PRE_NEWS_SHIELD_MIN_PROFIT_R,
    PRIMARY_RR,
    QUOTE_FRESHNESS_RETRY_SECONDS,
    REGIME_ATR_WINDOW_BARS_15M,
    THICK_ZONE_CE_THRESHOLD_ATR,
    THIN_LIQUIDITY_RISK_MULT,
    TRADE_RISK_FRACTION,
    US_SESSION_HOURS_UTC,
    US_SESSION_MAX_SL_MULT,
    core_slot_flow_id,
    core_slot_matching_origins,
    get_risk_profile,
    get_symbol_profile,
    normalize_closed_trade_pnl,
    resolve_dynamic_sl_tp_bounds,
)
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowConfig,
    TIMEFRAMES,
    check_late_session_setup_e21_exhaustion,
    evaluate_range_mean_reversion_signal,
    in_session_window,
    resolve_effective_flow_configs,
)
from app.indicators import adx, atr, wilder_rsi
from app.liquidity import Zone, build_pools_for_frame
from app import liquidity_context
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_trading import SymbolSpec
from app.vector_core import (
    MmapBundle,
    PriceStreamTensor,
    VECTOR_MMAP_ENV_VAR,
    build_subbar_fallback_arrays,
    first_true_offset as _vc_first_true_offset,
    load_merged_symbol_frames,
    load_tick_arrays,
    slice_price_stream_after,
    slice_price_stream_after_with_mask,
)
from app.effective_config import resolve_effective_config_snapshot
from app.flow_storage_identity import resolve_flow_db_path, resolve_flow_storage_identity
from app.lifecycle_contract import (
    ACTION_DEFENSIVE_LOCK,
    ACTION_EXTEND,
    EVENT_BE_ARMED,
    EVENT_DEFENSIVE_LOCK,
    EVENT_ENTRY,
    EVENT_EXIT_SL,
    EVENT_EXIT_TP,
    EVENT_OPEN,
    EVENT_PARTIAL_CLOSE,
    EVENT_PRE_NEWS_BE,
    EVENT_TP_EXTEND,
    decide_near_tp_action,
)
from app.smc_risk import (
    MAX_TP_EXTENSIONS,
    NEAR_TP_TRIGGER_FRACTION,
    check_max_spread_gate,
    classify_close_outcome,
    size_volume_for_risk,
)
from app.smc_strategy import (
    SMCZone,
    allowed_l1_zone_kinds,
    analyze_market_context,
    check_sfp_sweep_trigger,
    check_smart_antitrap_shield,
    confirmed_swings,
    detect_poi_zones_by_kind,
    determine_structure_bias,
    evaluate_flow_context_gate,
    find_ict_2022_zones,
    find_institutional_pois,
    find_liquidity_pools,
    find_order_blocks,
    find_silver_bullet_zones,
    find_unbroken_order_blocks,
    find_standalone_sfp_sweep,
    has_mss_displacement,
    is_in_dead_rollover,
)
from app.symbol_specs import CENT_SYMBOL_SPECS

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


def _passes_market_context_gate(
    t_sub: pd.DataFrame,
    s_sub: pd.DataFrame,
    m_sub: pd.DataFrame,
    *,
    poi_kind: str,
    side: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
) -> bool:
    snap = analyze_market_context(
        t_sub,
        s_sub,
        m_sub,
        trigger_tf=trig_tf,
        setup_tf=setup_tf,
        macro_tf=macro_tf,
        swing_left=swing_left,
        macro_swing_left=macro_swing_left,
    )
    return evaluate_flow_context_gate(
        snap,
        poi_kind=poi_kind,
        side=side,
        trigger_tf=trig_tf,
    ).allowed


def _prep_opposing_htf_ob_frames(
    frames: dict[str, pd.DataFrame],
    min_opposing_htf_ob_room_r: float | None,
) -> tuple[bool, pd.DataFrame, list[pd.Timestamp], pd.DataFrame, list[pd.Timestamp]]:
    need_ob = min_opposing_htf_ob_room_r is not None and float(min_opposing_htf_ob_room_r) > 0
    if not need_ob:
        return False, pd.DataFrame(), [], pd.DataFrame(), []
    h1_df = pd.DataFrame()
    h1_cls: list[pd.Timestamp] = []
    h4_df = pd.DataFrame()
    h4_cls: list[pd.Timestamp] = []
    raw_h1 = frames.get("1h", pd.DataFrame())
    if raw_h1 is not None and not raw_h1.empty:
        h1_df = raw_h1.sort_values("datetime").reset_index(drop=True)
        h1_cls = (pd.to_datetime(h1_df["datetime"], utc=True) + pd.Timedelta(hours=1)).tolist()
    raw_h4 = frames.get("4h", pd.DataFrame())
    if raw_h4 is not None and not raw_h4.empty:
        h4_df = raw_h4.sort_values("datetime").reset_index(drop=True)
        h4_cls = (pd.to_datetime(h4_df["datetime"], utc=True) + pd.Timedelta(hours=4)).tolist()
    return True, h1_df, h1_cls, h4_df, h4_cls


def _is_blocked_by_opposing_htf_ob(
    bc: pd.Timestamp,
    side: str,
    entry: float,
    risk: float,
    min_opposing_htf_ob_room_r: float | None,
    h1_df: pd.DataFrame,
    h1_cls: list[pd.Timestamp],
    h4_df: pd.DataFrame,
    h4_cls: list[pd.Timestamp],
) -> bool:
    if min_opposing_htf_ob_room_r is None or float(min_opposing_htf_ob_room_r) <= 0 or risk <= 0:
        return False
    opp_s = "buy" if side == "sell" else "sell"
    min_ob_r = float(min_opposing_htf_ob_room_r)
    for df_gh, cls_gh in ((h1_df, h1_cls), (h4_df, h4_cls)):
        if df_gh.empty:
            continue
        ix_h = bisect.bisect_right(cls_gh, bc) - 1
        if ix_h < 24:
            continue
        sub_gh = df_gh.iloc[max(0, ix_h - 60) : ix_h + 1].reset_index(drop=True)
        for ob_z in find_unbroken_order_blocks(sub_gh, opp_s, left=2):
            edge_px = float(ob_z.upper) if side == "sell" else float(ob_z.lower)
            dist_px = (entry - edge_px) if side == "sell" else (edge_px - entry)
            if 0.0 < dist_px < min_ob_r * risk:
                return True
    return False


@dataclass
class SimTrade:
    symbol: str
    flow_id: str
    entry_utc: pd.Timestamp
    exit_utc: pd.Timestamp
    side: str
    entry: float
    sl: float
    final_sl: float
    tp: float
    final_tp: float
    exit_px: float
    risk: float
    volume: float
    outcome: str
    r_mult: float
    note: str = ""
    lifecycle_note: str = ""
    tick_exact: bool = False


class SymbolPriceStream:

    def __init__(
        self,
        symbol: str,
        frames: dict[str, pd.DataFrame],
        start_utc: pd.Timestamp,
        parquet_dir: Path,
    ) -> None:
        self.symbol = symbol
        self.rp = get_risk_profile(symbol)
        self.tick_msc = np.empty(0, dtype=np.int64)
        self.tick_bid = np.empty(0, dtype=np.float64)
        self.tick_ask = np.empty(0, dtype=np.float64)
        self._load_ticks(parquet_dir, start_utc)

        self.sub_msc = np.empty(0, dtype=np.int64)
        self.sub_bid = np.empty(0, dtype=np.float64)
        self.sub_ask = np.empty(0, dtype=np.float64)
        self._build_subbar_fallback(frames, start_utc)

    def _load_ticks(self, parquet_dir: Path, start_utc: pd.Timestamp) -> None:
        self.tick_msc, self.tick_bid, self.tick_ask = load_tick_arrays(parquet_dir, self.symbol, start_utc)

    def _build_subbar_fallback(self, frames: dict[str, pd.DataFrame], start_utc: pd.Timestamp) -> None:
        self.sub_msc, self.sub_bid, self.sub_ask = build_subbar_fallback_arrays(
            frames,
            start_utc,
            float(self.rp.spread_cost),
        )

    @classmethod
    def from_tensor(cls, tensor: PriceStreamTensor) -> SymbolPriceStream:
        obj = cls.__new__(cls)
        obj.symbol = tensor.symbol
        obj.rp = get_risk_profile(tensor.symbol)
        obj.tick_msc = tensor.tick_msc
        obj.tick_bid = tensor.tick_bid
        obj.tick_ask = tensor.tick_ask
        obj.sub_msc = tensor.sub_msc
        obj.sub_bid = tensor.sub_bid
        obj.sub_ask = tensor.sub_ask
        return obj

    def data_quality_summary(self, start_utc: pd.Timestamp, *, is_24_7: bool = False) -> dict[str, Any]:
        start_msc = int(start_utc.timestamp() * 1000)
        if len(self.tick_msc) == 0:
            return {
                "symbol": self.symbol,
                "tick_count": 0,
                "tick_first_utc": None,
                "tick_last_utc": None,
                "max_intraday_tick_gap_sec": None,
                "stale_gaps_gt_120s_count": 0,
                "has_tick_data": False,
                "quality_warning": "no_ticks_ohlc_fallback_only",
            }
        i0 = int(np.searchsorted(self.tick_msc, start_msc, side="left"))
        sub = self.tick_msc[i0:]
        if len(sub) == 0:
            return {
                "symbol": self.symbol,
                "tick_count": 0,
                "tick_first_utc": None,
                "tick_last_utc": None,
                "max_intraday_tick_gap_sec": None,
                "stale_gaps_gt_120s_count": 0,
                "has_tick_data": False,
                "quality_warning": "no_ticks_in_window_ohlc_fallback_only",
            }
        diffs_sec = np.diff(sub).astype(np.float64) / 1000.0
        intraday = diffs_sec[diffs_sec <= 6 * 3600.0] if (not is_24_7 and len(diffs_sec) > 0) else diffs_sec
        max_gap = float(np.max(intraday)) if len(intraday) > 0 else 0.0
        stale_cnt = int(np.sum(intraday > 120.0)) if len(intraday) > 0 else 0
        warn = f"{stale_cnt} intraday tick gaps > 120s (max={max_gap:.1f}s)" if stale_cnt > 0 else None
        return {
            "symbol": self.symbol,
            "tick_count": int(len(sub)),
            "tick_first_utc": datetime.fromtimestamp(int(sub[0]) / 1000.0, tz=timezone.utc).isoformat(),
            "tick_last_utc": datetime.fromtimestamp(int(sub[-1]) / 1000.0, tz=timezone.utc).isoformat(),
            "max_intraday_tick_gap_sec": round(max_gap, 1),
            "stale_gaps_gt_120s_count": stale_cnt,
            "has_tick_data": True,
            "quality_warning": warn,
        }

    def resolve_entry(self, side: str, bar_close: pd.Timestamp, bar_close_bid: float) -> tuple[float, int, bool]:
        close_msc = _to_utc_msc(bar_close)
        if close_msc is None:
            close_msc = 0
        retry_ms = int(QUOTE_FRESHNESS_RETRY_SECONDS * 1000)
        if len(self.tick_msc) > 0:
            idx = int(np.searchsorted(self.tick_msc, close_msc, side="left"))
            if idx < len(self.tick_msc) and (self.tick_msc[idx] - close_msc) <= retry_ms:
                px = float(self.tick_ask[idx]) if side == "buy" else float(self.tick_bid[idx])
                return _snap_float(self.symbol, px), int(self.tick_msc[idx]), True
        slip = float(self.rp.slippage_cost)
        px = (bar_close_bid + float(self.rp.spread_cost) + slip) if side == "buy" else (bar_close_bid - slip)
        return _snap_float(self.symbol, px), close_msc, False

    def is_entry_spread_blocked(self, bar_close: pd.Timestamp, stop_loss_dist: float) -> bool:
        if len(self.tick_msc) == 0:
            return False
        close_msc = _to_utc_msc(bar_close)
        if close_msc is None:
            return True
        retry_ms = int(QUOTE_FRESHNESS_RETRY_SECONDS * 1000)
        idx = int(np.searchsorted(self.tick_msc, close_msc, side="left"))
        if idx < len(self.tick_msc) and (self.tick_msc[idx] - close_msc) <= retry_ms:
            return check_max_spread_gate(
                self.symbol,
                float(self.tick_bid[idx]),
                float(self.tick_ask[idx]),
                stop_loss_dist,
            ) is not None
        return False

    def slice_after(self, start_msc: int, max_days: int = 7) -> tuple[np.ndarray, np.ndarray, np.ndarray, bool]:
        return slice_price_stream_after(
            self.tick_msc,
            self.tick_bid,
            self.tick_ask,
            self.sub_msc,
            self.sub_bid,
            self.sub_ask,
            start_msc,
            max_days=max_days,
        )

    def slice_after_with_mask(self, start_msc: int, max_days: int = 7) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        return slice_price_stream_after_with_mask(
            self.tick_msc,
            self.tick_bid,
            self.tick_ask,
            self.sub_msc,
            self.sub_bid,
            self.sub_ask,
            start_msc,
            max_days=max_days,
        )


def _symbol_spec(symbol: str) -> SymbolSpec:
    raw = CENT_SYMBOL_SPECS.get(symbol)
    if raw is None:
        for k, v in CENT_SYMBOL_SPECS.items():
            if k.upper() == symbol.strip().upper():
                raw = v
                break
    if raw is None:
        raw = CENT_SYMBOL_SPECS["EURUSDc"]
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


def _snap_dec(symbol: str, val: Decimal) -> Decimal:
    spec = _symbol_spec(symbol)
    if spec.tick_size <= 0:
        return val
    steps = (val / spec.tick_size).quantize(Decimal("1"))
    snapped = steps * spec.tick_size
    return snapped.quantize(Decimal(1).scaleb(-spec.digits))


def _snap_float(symbol: str, val: float) -> float:
    return float(_snap_dec(symbol, Decimal(str(round(val, 8)))))


def _estimate_position_volume(
    symbol: str,
    side: str,
    entry: float,
    sl: float,
    *,
    live_cent_mode: bool,
    equity_raw: float | None = None,
    usd_rate: float | None = None,
    at_utc: pd.Timestamp | None = None,
) -> Decimal:
    spec = _symbol_spec(symbol)
    if equity_raw is None:
        risk_eq = Decimal("40.0")
    else:
        risk_eq = Decimal(str(equity_raw)) / (Decimal("100") if live_cent_mode else Decimal("1"))
    prof_ccy = str(spec.currency_profit or "USD").strip().upper()
    base_ccy = str(spec.currency_base or "").strip().upper()
    if prof_ccy in {"USD", "USC", "CENT", "CENTS", "EUC"}:
        prof_to_usd = Decimal("1")
    elif base_ccy == "USD" and entry > 0:
        prof_to_usd = Decimal("1") / Decimal(str(entry))
    elif usd_rate is not None and usd_rate > 0:
        prof_to_usd = Decimal("1") / Decimal(str(usd_rate))
    elif prof_ccy in {"JPY", "JPC"}:
        prof_to_usd = Decimal("1") / Decimal("155")
    else:
        prof_to_usd = Decimal("1")
    eff_risk_frac = TRADE_RISK_FRACTION
    if at_utc is not None and _check_pit_thin_liquidity_active(symbol, at_utc):
        eff_risk_frac = TRADE_RISK_FRACTION * THIN_LIQUIDITY_RISK_MULT
    try:
        return size_volume_for_risk(
            side=side,
            entry=_snap_dec(symbol, Decimal(str(entry))),
            stop_loss=_snap_dec(symbol, Decimal(str(sl))),
            equity=risk_eq,
            risk_fraction=eff_risk_frac,
            spec=spec,
            profit_to_usd=prof_to_usd,
        )
    except Exception:
        return spec.volume_min


def _to_utc_msc(ts: Any) -> int | None:
    if ts is None or isinstance(ts, bool) or (isinstance(ts, (float, np.floating)) and not math.isfinite(float(ts))):
        return None
    if type(ts).__name__ == "NaTType":
        return None
    if isinstance(ts, pd.Timestamp):
        if pd.isna(ts):
            return None
        if ts.tzinfo is None:
            return int(ts.tz_localize("UTC").timestamp() * 1000)
        return int(ts.timestamp() * 1000)
    if isinstance(ts, datetime):
        dt_utc = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)
        return int(dt_utc.timestamp() * 1000)
    parsed = pd.to_datetime(ts, utc=True, errors="coerce")
    if pd.isna(parsed):
        return None
    return int(parsed.timestamp() * 1000)


def _precompute_news_windows_msc(symbol: str) -> list[tuple[int, int, str]]:
    try:
        data = liquidity_context.load_liquidity_map()
    except Exception:
        data = None
    if not data or not isinstance(data, dict):
        return []
    windows = data.get("news_blackout_windows")
    if not isinstance(windows, list) or not windows:
        return []
    sym_ccys = liquidity_context.resolve_symbol_currencies(symbol)
    sym_up = symbol.strip().upper()
    out: list[tuple[int, int, str]] = []
    for win in windows:
        if not isinstance(win, dict) or win.get("enabled", True) is False:
            continue
        if not liquidity_context.window_applies_to_symbol(win, sym_up, sym_ccys):
            continue
        start_dt = liquidity_context._to_utc_dt(win.get("start_utc") or win.get("start"))
        end_dt = liquidity_context._to_utc_dt(win.get("end_utc") or win.get("end"))
        if start_dt is None or end_dt is None or end_dt < start_dt:
            continue
        st = int(start_dt.timestamp() * 1000)
        en = int(end_dt.timestamp() * 1000)
        title = str(win.get("title") or win.get("label") or "High-Impact News").strip()
        out.append((st, en, title))
    return sorted(out)


def _in_rollover(ts_utc: pd.Timestamp) -> bool:
    return is_in_dead_rollover(int(ts_utc.hour), int(ts_utc.minute))


def _ensure_dol_htf_overrides(
    frames: dict[str, pd.DataFrame],
    sl_tp_overrides: dict[str, Any] | None,
) -> dict[str, Any]:
    if not sl_tp_overrides:
        return {}
    if sl_tp_overrides.get("tp_mode") != "tiered_clear_path_dol" or "dol_htf_lookup" in sl_tp_overrides:
        return sl_tp_overrides
    h1_raw = _ensure_tf_frame(frames, "1h")
    h4_raw = _ensure_tf_frame(frames, "4h")
    h1_s = h1_raw.sort_values("datetime").reset_index(drop=True) if not h1_raw.empty else pd.DataFrame()
    h4_s = h4_raw.sort_values("datetime").reset_index(drop=True) if not h4_raw.empty else pd.DataFrame()
    h1_c = pd.to_datetime(h1_s["datetime"], utc=True) + TIMEFRAMES["1h"] if not h1_s.empty else pd.Series(dtype="datetime64[ns, UTC]")
    h4_c = pd.to_datetime(h4_s["datetime"], utc=True) + TIMEFRAMES["4h"] if not h4_s.empty else pd.Series(dtype="datetime64[ns, UTC]")
    patched = dict(sl_tp_overrides)
    patched["dol_htf_lookup"] = (h1_s, h1_c, h4_s, h4_c)
    return patched


def _load_experimental_configs() -> list[ExperimentalFlowConfig]:
    return resolve_effective_flow_configs()


def _sync_mt5_frames(store: ParquetOHLCVStore, symbols: list[str], tfs: set[str]) -> None:
    try:
        from app.market_data import MT5MarketDataService

        svc = MT5MarketDataService(get_settings())
        for sym in symbols:
            for tf in sorted(tfs):
                try:
                    df = svc.fetch_rates_sync(sym, tf, count=600)
                    if df is not None and not df.empty:
                        store.merge_frame(tf, sym, df)
                except Exception:
                    continue
    except Exception as exc:
        print(f"[!] Không thể sync MT5 ({exc}), dùng dữ liệu Parquet cục bộ.")


def _select_target_live(
    side: str,
    entry: Decimal,
    setup_df: pd.DataFrame,
    macro_df: pd.DataFrame,
    trig_df: pd.DataFrame,
    *,
    setup_tf: str,
    macro_tf: str,
    trig_tf: str,
    swing_left: int,
    min_reward: Decimal,
    max_reward: Decimal,
) -> Decimal | None:
    setup_label = "9m" if setup_tf == "9min" else setup_tf
    macro_label = macro_tf.upper() if not macro_df.empty else "H1"
    candidates: list[tuple[pd.DataFrame, str]] = [(setup_df, setup_tf)]
    if setup_label != setup_tf:
        candidates.append((setup_df, setup_label))
    candidates.append((macro_df, macro_label))
    if macro_label != "H4":
        candidates.append((macro_df, "H4"))
    if not trig_df.empty:
        candidates.append((trig_df, trig_tf))

    kind = "high" if side == "buy" else "low"
    target_bias = "sell" if side == "buy" else "buy"
    fallback: Decimal | None = None

    for frame, tf_lbl in candidates:
        if frame is None or frame.empty:
            continue
        zones = [
            Zone(
                lower=sw.price,
                upper=sw.price,
                kind="pivot",
                bias=target_bias,
                timeframe=tf_lbl,
                label=f"{tf_lbl} {kind} liquidity",
            )
            for sw in confirmed_swings(frame, left=swing_left, right=swing_left)
            if sw.kind == kind
        ]
        pools, _ = build_pools_for_frame(frame, zones, timeframe=tf_lbl)
        valid: list[Decimal] = []
        for pool in pools:
            lo_d, up_d = Decimal(str(pool.lower)), Decimal(str(pool.upper))
            if side == "buy":
                lvls = [lv for lv in (lo_d, up_d) if lv > entry]
                if lvls:
                    valid.append(min(lvls))
            else:
                lvls = [lv for lv in (lo_d, up_d) if lv < entry]
                if lvls:
                    valid.append(max(lvls))
        if not valid:
            continue
        nearest = min(valid, key=lambda v: abs(v - entry))
        if fallback is None:
            fallback = nearest
        qualifying = [t for t in valid if abs(t - entry) >= min_reward]
        qualifying_in_range = [t for t in qualifying if abs(t - entry) <= max_reward]
        if qualifying_in_range:
            return min(qualifying_in_range, key=lambda v: abs(v - entry))
        if qualifying:
            return min(qualifying, key=lambda v: abs(v - entry))
    return fallback


def _compute_live_sl_tp(
    symbol: str,
    flow_id: str,
    side: str,
    entry: float,
    zone: SMCZone,
    trig_df: pd.DataFrame,
    setup_df: pd.DataFrame,
    macro_df: pd.DataFrame,
    *,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    swing_left: int,
    buf_mult: float,
    primary_rr: float,
    min_opp_rr: float = MIN_OPPOSING_RR,
    max_opp_rr: float = MAX_OPPOSING_RR,
    cand_opp_tp: float | None = None,
    use_select_target: bool = False,
    adjust_tp_barriers: bool = False,
    buffer_cap_atr: float | None = None,
    sl_min_dist: float | None = None,
    sl_max_dist: float | None = None,
    max_sl_atr: float | None = None,
    max_sl_chase_atr: float | None = None,
    tp_floor_override: float | None = None,
    tp_ceiling_override: float | None = None,
    regime_atr_15m: float | None = None,
    tp_mode: str = "legacy_rr",
    poi_kind: str = "",
    eqh_tolerance_atr: float = 0.12,
    dol_params: liquidity_context.TieredDOLParams | None = None,
    dol_htf_lookup: tuple[pd.DataFrame, pd.Series, pd.DataFrame, pd.Series] | None = None,
) -> tuple[float, float, float] | None:
    if trig_df is None or len(trig_df) < 14 or not math.isfinite(float(entry)) or float(entry) <= 0:
        return None
    cur_atr = float(atr(trig_df, period=14).iloc[-1])
    if not math.isfinite(cur_atr) or cur_atr <= 0:
        return None

    rp = get_risk_profile(symbol)
    entry_d = Decimal(str(entry))
    atr_d = Decimal(str(round(cur_atr, 6)))
    buffer_d = atr_d * Decimal(str(buf_mult))
    eff_buf_cap = buffer_cap_atr if buffer_cap_atr is not None else EFFECTIVE_BUFFER_CAP_ATR
    local_buf = min(buffer_d, atr_d * Decimal(str(eff_buf_cap)))

    retest_win = min(len(trig_df), max(6, int(swing_left) * 3))
    recent = trig_df.tail(retest_win)
    is_sfp = str(zone.kind).lower() == "sfp_sweep"
    include_zone_edge = not is_sfp

    z_lo_f = float(zone.lower)
    z_hi_f = float(zone.upper)
    if not (math.isfinite(z_lo_f) and math.isfinite(z_hi_f)):
        return None
    zone_w = z_hi_f - z_lo_f
    if include_zone_edge and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * cur_atr:
        zone_anchor = Decimal(str(round(0.5 * (z_lo_f + z_hi_f), 6)))
    else:
        zone_anchor = Decimal(str(z_lo_f if side == "buy" else z_hi_f))
    zone_prot = zone_anchor - local_buf if side == "buy" else zone_anchor + local_buf

    if side == "buy":
        ext_f = float(recent["low"].min())
        if not math.isfinite(ext_f):
            return None
        local_ext = Decimal(str(ext_f))
        stop_cand = local_ext - local_buf
        if include_zone_edge:
            stop_cand = min(stop_cand, zone_prot)
        raw_dist_f = float(entry_d - stop_cand)
    else:
        ext_f = float(recent["high"].max())
        if not math.isfinite(ext_f):
            return None
        local_ext = Decimal(str(ext_f))
        stop_cand = local_ext + local_buf
        if include_zone_edge:
            stop_cand = max(stop_cand, zone_prot)
        raw_dist_f = float(stop_cand - entry_d)
    if not math.isfinite(raw_dist_f):
        return None

    chase_sl_cap = (
        float(max_sl_chase_atr)
        if max_sl_chase_atr is not None
        else (MAX_SL_CHASE_ATR_L2 if is_sfp else MAX_SL_CHASE_ATR_L1)
    )
    if raw_dist_f > chase_sl_cap * cur_atr:
        return None

    tf_mins = TIMEFRAMES.get(trig_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
    max_tf_scale_f = round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)
    tp_tf_scale_f = round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)
    eff_max_sl_atr = max_sl_atr if max_sl_atr is not None else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
    atr_sl_cap = atr_d * Decimal(str(eff_max_sl_atr))

    dyn_b = resolve_dynamic_sl_tp_bounds(
        symbol,
        sl_min_override=sl_min_dist,
        sl_max_override=sl_max_dist,
        tp_floor_override=tp_floor_override,
        tp_ceiling_override=tp_ceiling_override,
        max_tf_scale=max_tf_scale_f,
        tp_tf_scale=tp_tf_scale_f,
        regime_atr_15m=regime_atr_15m,
        current_price=float(entry),
    )
    if dyn_b["sl_min_override"] is not None:
        min_dist = max(
            Decimal(str(round(dyn_b["sl_min_override"], 6))),
            atr_d * Decimal(str(rp.atr_floor_mult)),
        )
    else:
        min_dist = max(
            Decimal(str(round(dyn_b["abs_min_dist"], 6))),
            min(Decimal(str(round(dyn_b["min_dist"], 6))), atr_d * Decimal(str(rp.atr_floor_mult))),
        )
    max_dist = Decimal(str(round(dyn_b["sl_max_dist"], 6)))

    try:
        bar_open_hr = int(pd.to_datetime(trig_df.iloc[-1]["datetime"], utc=True).hour)
        if US_SESSION_HOURS_UTC[0] <= bar_open_hr <= US_SESSION_HOURS_UTC[1]:
            max_dist = max_dist * US_SESSION_MAX_SL_MULT
            min_dist = max(min_dist, min(max_dist * Decimal("0.35"), atr_d * Decimal("0.95")))
    except Exception:
        pass
    max_dist = max(min_dist, min(max_dist, atr_sl_cap))

    if side == "buy":
        if stop_cand >= entry_d:
            stop_cand = entry_d - min_dist
        dist_d = entry_d - stop_cand
        if dist_d < min_dist:
            stop_cand = entry_d - min_dist
        elif dist_d > max_dist:
            stop_cand = entry_d - max_dist
    else:
        if stop_cand <= entry_d:
            stop_cand = entry_d + min_dist
        dist_d = stop_cand - entry_d
        if dist_d < min_dist:
            stop_cand = entry_d + min_dist
        elif dist_d > max_dist:
            stop_cand = entry_d + max_dist

    stop_cand = _snap_dec(symbol, stop_cand)
    risk_d = abs(entry_d - stop_cand)
    if risk_d <= 0:
        return None

    if tp_mode == "tiered_clear_path_dol":
        pit_at = _infer_frame_close_utc(trig_df, trig_tf)
        pit_pools = _get_pit_external_pools(symbol, pit_at, setup_df) if pit_at is not None else []
        h1_sub: pd.DataFrame | None = None
        h4_sub: pd.DataFrame | None = None
        if pit_at is not None and dol_htf_lookup is not None:
            h1_df_l, h1_cls_l, h4_df_l, h4_cls_l = dol_htf_lookup
            if not h1_df_l.empty and len(h1_cls_l) > 0:
                idx_h1 = int(h1_cls_l.searchsorted(pit_at, side="right"))
                if idx_h1 >= 25:
                    h1_sub = h1_df_l.iloc[max(0, idx_h1 - 70) : idx_h1].reset_index(drop=True)
            if not h4_df_l.empty and len(h4_cls_l) > 0:
                idx_h4 = int(h4_cls_l.searchsorted(pit_at, side="right"))
                if idx_h4 >= 25:
                    h4_sub = h4_df_l.iloc[max(0, idx_h4 - 70) : idx_h4].reset_index(drop=True)
        setup_dol_df = setup_df.tail(120).reset_index(drop=True) if setup_df is not None else None
        macro_dol_df = (
            macro_df.tail(80).reset_index(drop=True)
            if (macro_df is not None and len(macro_df) >= 25)
            else None
        )
        dol_res = liquidity_context.select_tiered_clear_path_dol_target(
            symbol=symbol,
            poi_kind=poi_kind or str(getattr(zone, "kind", "")),
            side=side,
            entry=entry_d,
            risk=risk_d,
            primary_rr=primary_rr,
            trig_df=trig_df.tail(300).reset_index(drop=True) if trig_df is not None else trig_df,
            setup_df=setup_dol_df,
            macro_df=macro_dol_df,
            htf_1h_df=h1_sub,
            htf_4h_df=h4_sub,
            swing_left=swing_left,
            eqh_tolerance_atr=eqh_tolerance_atr,
            external_pools=pit_pools,
            cur_atr=cur_atr,
            tp_floor_px=float(dyn_b["tp_floor"]),
            tp_ceiling_px=float(dyn_b["tp_ceiling"]),
            params=dol_params,
        )
        if dol_res.target is None or dol_res.rejected_gate is not None:
            return None
        snapped_dol_tp = _snap_dec(symbol, dol_res.target)
        return float(stop_cand), float(snapped_dol_tp), float(risk_d)

    min_rew = risk_d * Decimal(str(min_opp_rr))
    max_rew = min(risk_d * Decimal(str(max_opp_rr)), max(min_rew, atr_d * Decimal("2.5")))
    default_rew = risk_d * Decimal(str(primary_rr))

    if use_select_target:
        target_d = _select_target_live(
            side,
            entry_d,
            setup_df,
            macro_df,
            trig_df,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            trig_tf=trig_tf,
            swing_left=swing_left,
            min_reward=min_rew,
            max_reward=max_rew,
        )
        opp_d = Decimal(str(round(cand_opp_tp, 5))) if (cand_opp_tp is not None and cand_opp_tp > 0) else None
        if opp_d is not None and abs(opp_d - entry_d) >= min_rew:
            opp_rew = abs(opp_d - entry_d)
            if opp_rew > max_rew:
                target_d = entry_d + max_rew if side == "buy" else entry_d - max_rew
            else:
                target_d = opp_d
        elif target_d is None:
            target_d = entry_d + default_rew if side == "buy" else entry_d - default_rew
        else:
            rew = abs(target_d - entry_d)
            if rew > max_rew:
                target_d = entry_d + max_rew if side == "buy" else entry_d - max_rew
            elif rew < min_rew:
                target_d = entry_d + min_rew if side == "buy" else entry_d - min_rew
    else:
        target_d = entry_d + default_rew if side == "buy" else entry_d - default_rew

    tp_floor = Decimal(str(round(dyn_b["tp_floor"], 6)))
    tp_ceiling = Decimal(str(round(dyn_b["tp_ceiling"], 6)))
    rew_final = abs(target_d - entry_d)
    if rew_final > tp_ceiling:
        target_d = entry_d + tp_ceiling if side == "buy" else entry_d - tp_ceiling
    elif rew_final < tp_floor:
        target_d = entry_d + tp_floor if side == "buy" else entry_d - tp_floor

    if adjust_tp_barriers:
        try:
            pit_at = _infer_frame_close_utc(trig_df, trig_tf)
            pit_pools = _get_pit_external_pools(symbol, pit_at, setup_df) if pit_at is not None else None
            target_d = liquidity_context.adjust_tp_for_htf_barriers(
                symbol,
                side,
                entry_d,
                target_d,
                cur_atr,
                min_reward=risk_d * Decimal("1.2"),
                htf_frame=setup_df,
                external_pools=pit_pools,
            )
        except Exception as exc:
            raise RuntimeError(f"INVALID_DATA: TP barrier adjustment failed for {symbol}") from exc

    target_d = _snap_dec(symbol, target_d)
    if stop_cand <= Decimal("0") or target_d <= Decimal("0"):
        return None
    return float(stop_cand), float(target_d), float(risk_d)


def _first_true_offset(mask: np.ndarray) -> int | None:
    return _vc_first_true_offset(mask)


def _sim_forward_live_parity(
    symbol: str,
    stream: SymbolPriceStream,
    fill_msc: int,
    side: str,
    entry: float,
    sl: float,
    tp: float,
    risk: float,
    volume: Decimal,
    *,
    momentum_df: pd.DataFrame,
    momentum_close_msc: np.ndarray,
    opposing_walls: list[float],
    news_windows_msc: list[tuple[int, int, str]],
) -> dict[str, Any]:
    if hasattr(stream, "slice_after_with_mask"):
        t_msc, bids, asks, tick_mask = stream.slice_after_with_mask(fill_msc)
    else:
        t_msc, bids, asks, is_tick_fallback = stream.slice_after(fill_msc)
        tick_mask = np.full(len(t_msc), bool(is_tick_fallback), dtype=np.bool_)
    rp = get_risk_profile(symbol)
    spec = _symbol_spec(symbol)
    entry_d = _snap_dec(symbol, Decimal(str(entry)))
    init_risk_d = Decimal(str(risk))
    be_offset_d = Decimal(str(rp.be_offset))

    active_sl = float(sl)
    active_tp = float(tp)
    cur_vol = volume
    init_vol = volume
    realized_r_weighted = 0.0
    be_done = False
    ext_count = 0
    partial_done = False
    defensive_locked = False
    last_ext_try_msc = 0
    events_log: list[str] = []
    event_kinds: list[str] = [EVENT_ENTRY]

    if len(t_msc) == 0:
        ts_now = pd.Timestamp(fill_msc, unit="ms", tz="UTC")
        return {
            "outcome": "OPEN",
            "r_mult": 0.0,
            "exit_utc": ts_now,
            "exit_px": entry,
            "final_sl": active_sl,
            "final_tp": active_tp,
            "lifecycle_note": "no_ticks_after_entry",
            "lifecycle_events": [EVENT_ENTRY, EVENT_OPEN],
            "tick_exact": False,
        }

    exit_arr = bids if side == "buy" else asks
    is_buy = side == "buy"
    n_pts = len(t_msc)
    cur_idx = 0
    cached_levels: tuple[float, float] | None = None
    sl_idx_abs: int | None = None
    tp_idx_abs: int | None = None
    be_idx_abs: int | None = None
    cached_mom: tuple[int, pd.DataFrame] = (-1, pd.DataFrame())

    while cur_idx < n_pts:
        lvl_key = (active_sl, active_tp)
        if cached_levels != lvl_key:
            cached_levels = lvl_key
            rem_full = exit_arr[cur_idx:]
            sl_rel = _first_true_offset(rem_full <= active_sl if is_buy else rem_full >= active_sl)
            sl_idx_abs = (cur_idx + sl_rel) if sl_rel is not None else None
            tp_end = (sl_idx_abs + 1) if sl_idx_abs is not None else n_pts
            rem_tp = exit_arr[cur_idx:tp_end]
            tp_rel = _first_true_offset(rem_tp >= active_tp if is_buy else rem_tp <= active_tp)
            tp_idx_abs = (cur_idx + tp_rel) if tp_rel is not None else None

            be_idx_abs = None
            sl_prot = (active_sl < entry) if is_buy else (active_sl > entry)
            if sl_prot:
                cur_risk = (entry - active_sl) if is_buy else (active_sl - entry)
                if cur_risk > 0:
                    be_trig_px = (entry + float(BE_TRIGGER_RR) * cur_risk) if is_buy else (entry - float(BE_TRIGGER_RR) * cur_risk)
                    be_end = min(x for x in (sl_idx_abs, tp_idx_abs, n_pts) if x is not None)
                    rem_be = exit_arr[cur_idx:be_end]
                    be_rel = _first_true_offset(rem_be >= be_trig_px if is_buy else rem_be <= be_trig_px)
                    be_idx_abs = (cur_idx + be_rel) if be_rel is not None else None

        bound_idx = min(x for x in (sl_idx_abs, tp_idx_abs, n_pts) if x is not None)
        sl_off = (sl_idx_abs - cur_idx) if sl_idx_abs is not None else None
        tp_off = (tp_idx_abs - cur_idx) if tp_idx_abs is not None else None
        be_off = (be_idx_abs - cur_idx) if (be_idx_abs is not None and be_idx_abs >= cur_idx) else None
        sl_protective = (active_sl < entry) if is_buy else (active_sl > entry)

        rem_px = exit_arr[cur_idx:bound_idx]
        rem_t = t_msc[cur_idx:bound_idx]

        news_off: int | None = None
        news_title_hit = ""
        if sl_protective and news_windows_msc and len(rem_t) > 0:
            be_cand_px = float(_snap_dec(symbol, entry_d + be_offset_d if is_buy else entry_d - be_offset_d))
            sh_trig_px = (
                (entry + float(PRE_NEWS_SHIELD_MIN_PROFIT_R) * risk)
                if is_buy
                else (entry - float(PRE_NEWS_SHIELD_MIN_PROFIT_R) * risk)
            )
            t_cur_val = int(rem_t[0])
            t_end_val = int(rem_t[-1])
            for win in news_windows_msc:
                w_st, w_en, w_title = int(win[0]), int(win[1]), str(win[2])
                w_known = int(win[3]) if len(win) >= 4 else 0
                w_revoked = win[4] if len(win) >= 5 else None
                if news_off is not None and w_st > int(rem_t[news_off]):
                    break
                eff_st = max(w_st, t_cur_val, w_known)
                eff_en = min(w_en, int(w_revoked) - 1) if w_revoked is not None else w_en
                if eff_en < eff_st:
                    continue
                if w_st > t_end_val:
                    break
                i0 = int(np.searchsorted(rem_t, eff_st, side="left"))
                i1 = int(np.searchsorted(rem_t, eff_en, side="right"))
                if i0 >= i1:
                    continue
                seg = rem_px[i0:i1]
                cond = (seg >= sh_trig_px) & (seg > be_cand_px) if is_buy else (seg <= sh_trig_px) & (seg < be_cand_px)
                sub_off = _first_true_offset(cond)
                if sub_off is not None:
                    cand_off = i0 + sub_off
                    if news_off is None or cand_off < news_off:
                        news_off = cand_off
                        news_title_hit = w_title

        near_off: int | None = None
        tp_span = (active_tp - entry) if is_buy else (entry - active_tp)
        if tp_span > 0 and ext_count < MAX_TP_EXTENSIONS and len(rem_px) > 0:
            near_px = (entry + float(NEAR_TP_TRIGGER_FRACTION) * tp_span) if is_buy else (entry - float(NEAR_TP_TRIGGER_FRACTION) * tp_span)
            min_try_msc = last_ext_try_msc + 10_000
            start_near = int(np.searchsorted(rem_t, min_try_msc, side="left")) if last_ext_try_msc > 0 else 0
            if start_near < len(rem_px):
                seg_n = rem_px[start_near:]
                cond_n = (seg_n >= near_px) & (seg_n < active_tp) if is_buy else (seg_n <= near_px) & (seg_n > active_tp)
                sub_n = _first_true_offset(cond_n)
                if sub_n is not None:
                    near_off = start_near + sub_n

        candidates: list[tuple[int, int, str]] = []
        if sl_off is not None:
            candidates.append((sl_off, 0, "SL"))
        if tp_off is not None:
            candidates.append((tp_off, 1, "TP"))
        if be_off is not None:
            candidates.append((be_off, 2, "BE"))
        if news_off is not None:
            candidates.append((news_off, 3, "NEWS"))
        if near_off is not None:
            candidates.append((near_off, 4, "NEAR_TP"))

        if not candidates:
            break

        ev_off, _, ev_kind = min(candidates, key=lambda x: (x[0], x[1]))
        ev_idx = cur_idx + ev_off
        ev_msc = int(t_msc[ev_idx])
        ev_px = float(exit_arr[ev_idx])

        if ev_kind == "SL":
            ev_is_tick = bool(tick_mask[ev_idx])
            fill_exit = (min(active_sl, ev_px) if is_buy else max(active_sl, ev_px)) if ev_is_tick else active_sl
            leg_r = ((fill_exit - entry) / risk) if is_buy else ((entry - fill_exit) / risk)
            rem_frac = float(cur_vol / init_vol) if init_vol > 0 else 1.0
            total_r = realized_r_weighted + rem_frac * leg_r
            if partial_done or ext_count > 0 or defensive_locked:
                out_lbl = "TRAIL" if total_r > 0 else "SL"
            elif be_done:
                out_lbl = "BE"
            else:
                out_lbl = "SL"
            return {
                "outcome": out_lbl,
                "r_mult": round(total_r, 3),
                "exit_utc": pd.Timestamp(ev_msc, unit="ms", tz="UTC"),
                "exit_px": fill_exit,
                "final_sl": active_sl,
                "final_tp": active_tp,
                "lifecycle_note": " -> ".join(events_log) if events_log else "direct_sl",
                "lifecycle_events": [*event_kinds, EVENT_EXIT_SL],
                "tick_exact": bool(tick_mask[: ev_idx + 1].all()),
            }

        if ev_kind == "TP":
            fill_exit = active_tp
            leg_r = ((fill_exit - entry) / risk) if is_buy else ((entry - fill_exit) / risk)
            rem_frac = float(cur_vol / init_vol) if init_vol > 0 else 1.0
            total_r = realized_r_weighted + rem_frac * leg_r
            events_log.append(f"TP@{fill_exit:g}")
            return {
                "outcome": "TP",
                "r_mult": round(total_r, 3),
                "exit_utc": pd.Timestamp(ev_msc, unit="ms", tz="UTC"),
                "exit_px": fill_exit,
                "final_sl": active_sl,
                "final_tp": active_tp,
                "lifecycle_note": " -> ".join(events_log),
                "lifecycle_events": [*event_kinds, EVENT_EXIT_TP],
                "tick_exact": bool(tick_mask[: ev_idx + 1].all()),
            }

        if ev_kind == "BE":
            new_sl_d = _snap_dec(symbol, entry_d + be_offset_d if is_buy else entry_d - be_offset_d)
            cur_sl_now = Decimal(str(round(active_sl, 6)))
            if cur_sl_now > Decimal("0"):
                new_sl_d = max(cur_sl_now, new_sl_d) if is_buy else min(cur_sl_now, new_sl_d)
            ev_px_d = Decimal(str(round(ev_px, 6)))
            be_side_valid = (new_sl_d < ev_px_d) if is_buy else (new_sl_d > ev_px_d)
            if be_side_valid and new_sl_d != cur_sl_now:
                active_sl = float(new_sl_d)
                be_done = True
                events_log.append(f"BE1.2R(sl={active_sl:g})")
                event_kinds.append(EVENT_BE_ARMED)
                cur_idx = ev_idx
            else:
                cur_idx = ev_idx + 1
            continue

        if ev_kind == "NEWS":
            new_sl_d = _snap_dec(symbol, entry_d + be_offset_d if is_buy else entry_d - be_offset_d)
            cur_sl_now = Decimal(str(round(active_sl, 6)))
            if cur_sl_now > Decimal("0"):
                new_sl_d = max(cur_sl_now, new_sl_d) if is_buy else min(cur_sl_now, new_sl_d)
            ev_px_d = Decimal(str(round(ev_px, 6)))
            be_side_valid = (new_sl_d < ev_px_d) if is_buy else (new_sl_d > ev_px_d)
            if be_side_valid and new_sl_d != cur_sl_now:
                active_sl = float(new_sl_d)
                be_done = True
                events_log.append(f"PreNewsBE[{news_title_hit[:18]}](sl={active_sl:g})")
                event_kinds.append(EVENT_PRE_NEWS_BE)
                cur_idx = ev_idx
            else:
                cur_idx = ev_idx + 1
            continue

        if ev_kind == "NEAR_TP":
            last_ext_try_msc = ev_msc
            m_end = int(bisect.bisect_right(momentum_close_msc, ev_msc))
            if cached_mom[0] != m_end:
                cached_mom = (m_end, momentum_df.iloc[max(0, m_end - 60) : m_end] if m_end >= 14 else pd.DataFrame())
            f_mom = cached_mom[1]
            eff_opp_walls = (
                _opposing_macro_walls(symbol, side, f_mom, at_utc=pd.Timestamp(ev_msc, unit="ms", tz="UTC"))
                if not f_mom.empty
                else opposing_walls
            )
            cur_px_d = Decimal(str(round(ev_px, 6)))
            cur_sl_d = Decimal(str(round(active_sl, 6)))
            cur_tp_d = Decimal(str(round(active_tp, 6)))

            decision = decide_near_tp_action(
                side=side,
                entry=entry_d,
                current_sl=cur_sl_d,
                current_tp=cur_tp_d,
                current_price=cur_px_d,
                frame_15m=f_mom,
                extension_count=ext_count,
                initial_risk=init_risk_d,
                opposing_levels=eff_opp_walls,
                partial_done=partial_done,
                defensive_locked=defensive_locked,
                current_volume=cur_vol,
                volume_spec_provider=lambda: (spec.volume_min, spec.volume_step),
            )
            if decision.action == ACTION_EXTEND:
                if decision.wants_partial:
                    partial_done = True
                    part_vol = decision.partial_volume
                    part_r = ((ev_px - entry) / risk) if is_buy else ((entry - ev_px) / risk)
                    realized_r_weighted += float(part_vol / init_vol) * part_r
                    cur_vol = decision.remaining_volume
                    events_log.append(f"Part50%@{ev_px:g}")
                    event_kinds.append(EVENT_PARTIAL_CLOSE)
                ext_sl, ext_tp, _ = decision.extension_levels(decision.wants_partial)
                snapped_ext_sl = _snap_dec(symbol, ext_sl)
                if cur_sl_d > Decimal("0"):
                    snapped_ext_sl = max(cur_sl_d, snapped_ext_sl) if is_buy else min(cur_sl_d, snapped_ext_sl)
                if (is_buy and snapped_ext_sl >= cur_px_d) or ((not is_buy) and snapped_ext_sl <= cur_px_d):
                    snapped_ext_sl = cur_sl_d
                active_sl = float(snapped_ext_sl)
                active_tp = float(_snap_dec(symbol, ext_tp))
                ext_count += 1
                be_done = True
                events_log.append(f"Ext{ext_count}(sl={active_sl:g},tp={active_tp:g})")
                event_kinds.append(EVENT_TP_EXTEND)
            elif decision.action == ACTION_DEFENSIVE_LOCK and decision.new_sl is not None:
                snapped_def_sl = _snap_dec(symbol, decision.new_sl)
                if cur_sl_d > Decimal("0"):
                    snapped_def_sl = max(cur_sl_d, snapped_def_sl) if is_buy else min(cur_sl_d, snapped_def_sl)
                def_side_valid = (snapped_def_sl < cur_px_d) if is_buy else (snapped_def_sl > cur_px_d)
                if def_side_valid and snapped_def_sl != cur_sl_d:
                    active_sl = float(snapped_def_sl)
                    defensive_locked = True
                    be_done = True
                    events_log.append(f"DefLock38%(sl={active_sl:g})")
                    event_kinds.append(EVENT_DEFENSIVE_LOCK)

            cur_idx = ev_idx + 1
            continue

    last_px = float(exit_arr[-1])
    leg_r_open = ((last_px - entry) / risk) if is_buy else ((entry - last_px) / risk)
    rem_frac = float(cur_vol / init_vol) if init_vol > 0 else 1.0
    total_open_r = realized_r_weighted + rem_frac * leg_r_open
    return {
        "outcome": "OPEN",
        "r_mult": round(total_open_r, 3),
        "exit_utc": pd.Timestamp(int(t_msc[-1]), unit="ms", tz="UTC"),
        "exit_px": last_px,
        "final_sl": active_sl,
        "final_tp": active_tp,
        "lifecycle_note": " -> ".join(events_log) if events_log else "holding",
        "lifecycle_events": [*event_kinds, EVENT_OPEN],
        "tick_exact": bool(tick_mask.all()),
    }


def _infer_frame_close_utc(df: pd.DataFrame | None, tf: str | None = None) -> pd.Timestamp | None:
    if df is None or df.empty or "datetime" not in df.columns:
        return None
    try:
        dt_last = pd.to_datetime(df["datetime"].iloc[-1], utc=True)
        if tf and tf in TIMEFRAMES:
            return dt_last + TIMEFRAMES[tf]
        if len(df) >= 2:
            diffs = pd.to_datetime(df["datetime"].tail(20), utc=True).diff().dropna()
            pos_diffs = diffs[diffs > pd.Timedelta(0)]
            if not pos_diffs.empty:
                return dt_last + pos_diffs.min()
        return dt_last + pd.Timedelta(hours=1)
    except Exception:
        return None


def _opposing_macro_walls(
    symbol: str,
    side: str,
    htf_frame: pd.DataFrame,
    at_utc: pd.Timestamp | None = None,
) -> list[float]:
    try:
        opp_side = "sell" if side == "buy" else "buy"
        eff_at = at_utc if at_utc is not None else _infer_frame_close_utc(htf_frame)
        if eff_at is None:
            return []
        pools = _get_pit_external_pools(symbol, eff_at, htf_frame)
        out: list[float] = []
        for p in pools:
            if getattr(p, "side", None) != opp_side:
                continue
            if str(getattr(p, "kind", "")).lower() not in liquidity_context.MACRO_WALL_KINDS:
                continue
            px = float(p.price)
            if math.isfinite(px) and px > 0.0:
                out.append(px)
        return out
    except Exception:
        return []


_MAP_ARCHIVE_CACHE: dict[Any, Any] = {}
_AVOID_ARCHIVE_CACHE: dict[Any, Any] = {}
_THIN_ARCHIVE_CACHE: dict[Any, Any] = {}
_BT_ARCHIVE_DIR_CACHE: dict[tuple[str, str], Path | None] = {}
_ORIG_BT_GET_EXT_POOLS = liquidity_context.get_external_liquidity_pools
_ORIG_BT_GET_EFF_MIN_SCORE = liquidity_context.get_effective_min_pool_score
_ORIG_BT_CHECK_THIN_LIQ = liquidity_context.check_thin_liquidity_active


def _live_map_generated_at_utc() -> pd.Timestamp | None:
    try:
        mdata = liquidity_context.load_liquidity_map() or {}
        raw_gen = mdata.get("updated_at") or mdata.get("generated_at")
        if raw_gen:
            gts = pd.to_datetime(raw_gen, utc=True, errors="coerce")
            if not pd.isna(gts):
                return pd.Timestamp(gts)
    except Exception:
        return None
    return None


def _resolve_bt_archive_dir() -> Path | None:
    cache_path = getattr(liquidity_context, "_CACHE_PATH", None)
    default_path = getattr(liquidity_context, "DEFAULT_MAP_PATH", None)
    if default_path is None:
        return None
    key = ("" if cache_path is None else str(cache_path), str(default_path))
    if key in _BT_ARCHIVE_DIR_CACHE:
        return _BT_ARCHIVE_DIR_CACHE[key]
    def_resolved = Path(default_path).resolve()
    if cache_path is not None and Path(cache_path).resolve() != def_resolved:
        _BT_ARCHIVE_DIR_CACHE[key] = None
        return None
    res = def_resolved.parent / "map_plan_history"
    _BT_ARCHIVE_DIR_CACHE[key] = res
    return res


def _pit_external_pool_cache_bucket(symbol: str, at_utc: pd.Timestamp) -> int:
    at_ts = pd.to_datetime(at_utc, utc=True)
    if liquidity_context.get_external_liquidity_pools is not _ORIG_BT_GET_EXT_POOLS:
        return int(at_ts.timestamp())
    arch_dir = _resolve_bt_archive_dir()
    if arch_dir is not None:
        sym_up = symbol.strip().upper()
        cache_k = (str(arch_dir), sym_up)
        if cache_k not in _MAP_ARCHIVE_CACHE:
            try:
                from app.map_plan_archive import MapPlanArchiveIndex

                _MAP_ARCHIVE_CACHE[cache_k] = MapPlanArchiveIndex(symbol, archive_dir=arch_dir)
            except Exception:
                _MAP_ARCHIVE_CACHE[cache_k] = None
        idx = _MAP_ARCHIVE_CACHE.get(cache_k)
        if idx is not None and idx.snapshot_count > 0:
            pos = idx.snapshot_pos_at(at_ts)
            if pos >= 0:
                return pos
        live_gen = _live_map_generated_at_utc()
        if live_gen is None or at_ts < live_gen:
            return -1
    return int(at_ts.timestamp())


def _get_pit_external_pools(
    symbol: str,
    at_utc: pd.Timestamp,
    htf_frame: pd.DataFrame,
) -> list:
    at_ts = pd.to_datetime(at_utc, utc=True)
    if liquidity_context.get_external_liquidity_pools is not _ORIG_BT_GET_EXT_POOLS:
        raw_mock = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
        return [
            p for p in raw_mock
            if getattr(p, "formed_at", None) is None or pd.to_datetime(p.formed_at, utc=True) < at_ts
        ]
    arch_dir = _resolve_bt_archive_dir()
    if arch_dir is not None:
        sym_up = symbol.strip().upper()
        cache_k = (str(arch_dir), sym_up)
        if cache_k not in _MAP_ARCHIVE_CACHE:
            try:
                from app.map_plan_archive import MapPlanArchiveIndex

                _MAP_ARCHIVE_CACHE[cache_k] = MapPlanArchiveIndex(symbol, archive_dir=arch_dir)
            except Exception:
                _MAP_ARCHIVE_CACHE[cache_k] = None
        idx = _MAP_ARCHIVE_CACHE.get(cache_k)
        if idx is not None and idx.snapshot_count > 0:
            pit_pools = idx.get_pools_at(at_ts, htf_frame=htf_frame)
            if pit_pools is not None:
                return pit_pools
        live_gen = _live_map_generated_at_utc()
        if live_gen is None or at_ts < live_gen:
            return []
    raw_pools = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
    return [
        p for p in raw_pools
        if getattr(p, "formed_at", None) is None or pd.to_datetime(p.formed_at, utc=True) < at_ts
    ]


def _check_pit_thin_liquidity_active(
    symbol: str,
    at_utc: pd.Timestamp,
) -> bool:
    at_ts = pd.to_datetime(at_utc, utc=True, errors="coerce")
    if pd.isna(at_ts):
        return False
    if liquidity_context.check_thin_liquidity_active is not _ORIG_BT_CHECK_THIN_LIQ:
        return liquidity_context.check_thin_liquidity_active(symbol, at_ts) is not None
    arch_dir = _resolve_bt_archive_dir()
    if arch_dir is not None:
        sym_up = symbol.strip().upper()
        cache_k = (str(arch_dir), sym_up)
        if cache_k not in _THIN_ARCHIVE_CACHE:
            try:
                from app.map_plan_archive import load_archived_thin_windows_pit_msc

                _THIN_ARCHIVE_CACHE[cache_k] = load_archived_thin_windows_pit_msc(symbol, archive_dir=arch_dir)
            except Exception:
                _THIN_ARCHIVE_CACHE[cache_k] = []
        at_msc = int(at_ts.timestamp() * 1000)
        for w_st, w_en, _w_title, _w_sc, w_known, w_rev in _THIN_ARCHIVE_CACHE.get(cache_k, ()):
            if w_known <= at_msc and (w_rev is None or at_msc < int(w_rev)) and w_st <= at_msc <= w_en:
                return True
        live_gen = _live_map_generated_at_utc()
        if live_gen is None or at_ts < live_gen:
            return False
    return liquidity_context.check_thin_liquidity_active(symbol, at_ts) is not None


def _get_pit_effective_min_pool_score(
    symbol: str,
    price: float | None,
    at_utc: pd.Timestamp,
) -> tuple[float, str | None]:
    if liquidity_context.get_effective_min_pool_score is not _ORIG_BT_GET_EFF_MIN_SCORE:
        return liquidity_context.get_effective_min_pool_score(symbol, price, at_utc)
    at_ts = pd.to_datetime(at_utc, utc=True)
    arch_dir = _resolve_bt_archive_dir()
    if arch_dir is not None:
        sym_up = symbol.strip().upper()
        cache_k = (str(arch_dir), sym_up)
        if cache_k not in _AVOID_ARCHIVE_CACHE:
            try:
                from app.map_plan_archive import MapPlanAvoidZoneArchiveIndex

                _AVOID_ARCHIVE_CACHE[cache_k] = MapPlanAvoidZoneArchiveIndex(symbol, archive_dir=arch_dir)
            except Exception:
                _AVOID_ARCHIVE_CACHE[cache_k] = None
        if cache_k not in _THIN_ARCHIVE_CACHE:
            try:
                from app.map_plan_archive import load_archived_thin_windows_pit_msc

                _THIN_ARCHIVE_CACHE[cache_k] = load_archived_thin_windows_pit_msc(symbol, archive_dir=arch_dir)
            except Exception:
                _THIN_ARCHIVE_CACHE[cache_k] = []
        idx = _AVOID_ARCHIVE_CACHE.get(cache_k)
        hit_snap = False
        az_sc = None
        az_note = None
        if idx is not None and idx.snapshot_count > 0:
            hit_snap, az_sc, az_note = idx.lookup_at(price, at_ts)
        live_gen = _live_map_generated_at_utc()
        if hit_snap or live_gen is None or at_ts < live_gen:
            from app.configs import get_plan_profile

            plan_prof = get_plan_profile(symbol)
            req = float(plan_prof.base_min_pool_score)
            reasons: list[str] = []
            if plan_prof.weekend_min_pool_score > req and at_ts.weekday() >= 5:
                req = float(plan_prof.weekend_min_pool_score)
                reasons.append("weekend_thin_book")
            at_msc = int(at_ts.timestamp() * 1000)
            for w_st, w_en, w_title, w_sc, w_known, w_rev in _THIN_ARCHIVE_CACHE.get(cache_k, ()):
                if w_known <= at_msc and (w_rev is None or at_msc < int(w_rev)) and w_st <= at_msc <= w_en:
                    if w_sc > req:
                        req = float(w_sc)
                    reasons.append(f"thin_liquidity:{w_title}")
            if hit_snap and az_sc is not None and az_note is not None:
                if az_sc > req:
                    req = float(az_sc)
                reasons.append(az_note)
            return req, (", ".join(reasons) if reasons else None)
    return liquidity_context.get_effective_min_pool_score(symbol, price, at_ts)


def _merge_archived_news_windows(
    symbol: str,
    current_wins: list[tuple[int, int, str]],
) -> list[tuple[Any, ...]]:
    try:
        from app.map_plan_archive import load_archived_news_windows_pit_msc

        archived = load_archived_news_windows_pit_msc(symbol)
    except Exception:
        archived = []
    cur_known = 0
    try:
        mdata = liquidity_context.load_liquidity_map() or {}
        raw_gen = mdata.get("updated_at") or mdata.get("generated_at")
        if raw_gen:
            gts = pd.to_datetime(raw_gen, utc=True, errors="coerce")
            if not pd.isna(gts):
                cur_known = int(gts.timestamp() * 1000)
    except Exception:
        cur_known = 0
    merged: list[tuple[int, int, str, int, int | None]] = []
    open_idx_by_span: dict[tuple[int, int], int] = {}
    for row in archived:
        st, en, title, known = int(row[0]), int(row[1]), str(row[2]), int(row[3])
        revoked = int(row[4]) if len(row) >= 5 and row[4] is not None else None
        idx = len(merged)
        merged.append((st, en, title, known, revoked))
        if revoked is None:
            open_idx_by_span[(st, en)] = idx
    for win in current_wins:
        st, en, title = int(win[0]), int(win[1]), str(win[2])
        known = int(win[3]) if len(win) >= 4 else cur_known
        revoked = int(win[4]) if len(win) >= 5 and win[4] is not None else None
        span = (st, en)
        open_idx = open_idx_by_span.get(span)
        if revoked is None and open_idx is not None:
            prev = merged[open_idx]
            if known < prev[3]:
                merged[open_idx] = (st, en, title, known, None)
        else:
            idx = len(merged)
            merged.append((st, en, title, known, revoked))
            if revoked is None:
                open_idx_by_span[span] = idx
    merged.sort(key=lambda x: (x[0], x[3]))
    return merged


def _check_pit_news_blackout(
    symbol: str,
    ts_utc: pd.Timestamp,
    news_windows_msc: list[tuple[Any, ...]],
) -> bool:
    ts_msc = _to_utc_msc(ts_utc)
    if ts_msc is None:
        return False
    for win in news_windows_msc:
        w_st, w_en = int(win[0]), int(win[1])
        w_known = int(win[3]) if len(win) >= 4 else 0
        w_revoked = win[4] if len(win) >= 5 else None
        if w_known <= ts_msc and (w_revoked is None or ts_msc < int(w_revoked)) and w_st <= ts_msc <= w_en:
            return True
    return False


def _series_to_epoch_msc(dt_series: pd.Series) -> np.ndarray:
    s = pd.to_datetime(dt_series, utc=True, errors="coerce")
    ns = s.dt.as_unit("ns").astype("int64").to_numpy(dtype=np.int64)
    out = ns // 1_000_000
    nat_mask = s.isna().to_numpy(dtype=bool)
    if nat_mask.any():
        out = out.copy()
        out[nat_mask] = np.iinfo(np.int64).max
    return out


def _prep_f15_momentum(
    frames: dict[str, pd.DataFrame],
    t_df: pd.DataFrame,
    t_dt: pd.Timedelta,
    t_cls_msc: np.ndarray,
) -> tuple[pd.DataFrame, np.ndarray]:
    if t_df is not None and not t_df.empty and len(t_df) >= 14:
        return t_df, t_cls_msc
    f15 = frames.get("15min", pd.DataFrame())
    if f15 is None or f15.empty:
        return t_df, t_cls_msc
    f15_sorted = f15.sort_values("datetime").reset_index(drop=True)
    f15_dt = TIMEFRAMES["15min"]
    f15_msc = _series_to_epoch_msc(pd.to_datetime(f15_sorted["datetime"], utc=True) + f15_dt)
    return f15_sorted, f15_msc


def _build_f15_atr_lookup(frames: dict[str, pd.DataFrame]) -> tuple[np.ndarray, np.ndarray]:
    f15 = frames.get("15min", pd.DataFrame())
    if f15 is None or len(f15) < 20:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64)
    f15_sorted = f15.sort_values("datetime").reset_index(drop=True)
    f15_msc = _series_to_epoch_msc(pd.to_datetime(f15_sorted["datetime"], utc=True) + TIMEFRAMES["15min"])
    atr15 = atr(f15_sorted, period=14).to_numpy(dtype=np.float64)
    return f15_msc, atr15


def _lookup_causal_regime_atr15(
    bar_close: pd.Timestamp,
    f15_atr_msc: np.ndarray,
    f15_atr_arr: np.ndarray,
    symbol: str,
    entry_price: float,
) -> float | None:
    if len(f15_atr_msc) >= 64:
        bc_msc = int(bar_close.timestamp() * 1000)
        k = int(bisect.bisect_right(f15_atr_msc, bc_msc))
        if k >= 64:
            slc = f15_atr_arr[max(0, k - REGIME_ATR_WINDOW_BARS_15M) : k]
            fin = slc[np.isfinite(slc) & (slc > 0)]
            if len(fin) >= 48:
                return float(np.median(fin))
    return None


def backtest_l1_v2_flow(
    symbol: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    ob_only: bool,
    composite_poi: bool = False,
    swing_left: int,
    disp_mult: float,
    buf_mult: float,
    primary_rr: float,
    align_setup: bool,
    london_ny_only: bool = False,
    trigger_invalidation: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    max_chase: float = L1_MAX_CHASE_ATR,
    max_mss_body: float = L1_MAX_MSS_BODY_ATR,
    max_macro_e21_counter_atr: float | None = None,
    late_session_start_utc: int | None = None,
    late_session_max_setup_e21_stretch_atr: float | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []

    allowed_kinds = allowed_l1_zone_kinds(ob_only=ob_only, composite_poi=composite_poi)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_times = pd.to_datetime(t_df["datetime"], utc=True)
    t_cls = t_times + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_arr = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    warmup_cut = start_utc - pd.Timedelta(days=5)
    i0 = max(30, int(t_cls.searchsorted(warmup_cut)))

    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    active_stack: list[dict[str, Any]] = []
    cached_macro: tuple[int, str | None] = (-1, None)
    cached_setup_key: tuple[int, str | None] = (-1, None)
    cached_obs: list[SMCZone] = []
    cached_s_sub: pd.DataFrame = pd.DataFrame()
    cached_setup_struct: str | None = None
    s_last_open: pd.Timestamp | None = None

    for i in range(i0, len(t_df)):
        bar_open = t_times.iloc[i]
        bar_close = t_cls.iloc[i]
        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue

        if cached_macro[0] != idx_m:
            m_sub_bias = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            cached_macro = (idx_m, determine_structure_bias(m_sub_bias, left=swing_left))
        bias = cached_macro[1]
        if bias is None:
            active_stack.clear()
            continue

        if cached_setup_key != (idx_s, bias):
            cached_setup_key = (idx_s, bias)
            cached_s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            s_last_raw_dt = pd.Timestamp(cached_s_sub.iloc[-1]["datetime"])
            s_last_open = (
                s_last_raw_dt.tz_localize("UTC")
                if s_last_raw_dt.tzinfo is None
                else s_last_raw_dt.tz_convert("UTC")
            )
            cached_setup_struct = determine_structure_bias(cached_s_sub.tail(60).reset_index(drop=True), left=swing_left)
            s_zone_win = cached_s_sub.tail(80).reset_index(drop=True)
            local_bias = determine_structure_bias(s_zone_win, left=swing_left)
            is_counter_local = bool(local_bias is not None and local_bias != bias)
            cached_obs = find_order_blocks(s_zone_win, bias, left=swing_left)
            s_last_row = s_zone_win.iloc[-1]
            s_last_time = pd.Timestamp(s_last_row["datetime"])
            c_last_s = float(s_last_row["close"])
            l_last_s, h_last_s = float(s_last_row["low"]), float(s_last_row["high"])
            cur_atr_s = float(t_atr_arr[i])
            tol_inv_s = L1_RETEST_BREATHING_ATR * cur_atr_s if (math.isfinite(cur_atr_s) and cur_atr_s > 0) else 0.0

            eps = [
                ep for ep in find_institutional_pois(
                    s_zone_win,
                    bias,
                    left=swing_left,
                    strong_ob_only=True,
                    max_prior_touches=L1_MAX_PRIOR_TOUCHES,
                    reject_deep_mitigated=L1_REJECT_DEEP_MITIGATED,
                    is_counter_local=is_counter_local,
                    discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
                    composite_poi=composite_poi,
                )
                if pd.Timestamp(ep.zone.formed_at) < s_last_time
                and (allowed_kinds is None or ep.zone.kind in allowed_kinds)
            ]
            eps_sorted = sorted(eps, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
            picked = eps_sorted[:L1_POI_STACK_SIZE]
            if len(eps_sorted) > L1_POI_STACK_SIZE:
                ext_ep = min(eps_sorted, key=lambda ep: ep.zone.lower if bias == "buy" else -ep.zone.upper)
                if ext_ep not in picked:
                    picked[-1] = ext_ep

            surviving: list[dict[str, Any]] = []
            for it in active_stack:
                z_it = it["zone"]
                if z_it.side != bias:
                    continue
                if allowed_kinds is not None and z_it.kind not in allowed_kinds:
                    continue
                if (z_it.side == "buy" and c_last_s < z_it.lower - tol_inv_s) or (
                    z_it.side == "sell" and c_last_s > z_it.upper + tol_inv_s
                ):
                    continue
                if is_counter_local and (
                    (bias == "buy" and it["dr_pos"] > L1_DISCOUNT_PULLBACK_CAP)
                    or (bias == "sell" and it["dr_pos"] < (1.0 - L1_DISCOUNT_PULLBACK_CAP))
                ):
                    continue
                if it["stage"] == "candidate" and s_last_time > pd.Timestamp(z_it.formed_at):
                    if l_last_s <= z_it.upper and h_last_s >= z_it.lower:
                        it["stage"] = "retest"
                        it["retest_at"] = s_last_time
                surviving.append(it)

            existing_map = {(it["zone"].kind, pd.Timestamp(it["zone"].formed_at)): it for it in surviving}
            new_stack: list[dict[str, Any]] = []
            seen_keys: set[tuple[str, pd.Timestamp]] = set()
            for it in surviving:
                if it["stage"] == "retest":
                    z_it = it["zone"]
                    k_it = (z_it.kind, pd.Timestamp(z_it.formed_at))
                    new_stack.append(it)
                    seen_keys.add(k_it)
            for ep in picked:
                k_ep = (ep.zone.kind, pd.Timestamp(ep.zone.formed_at))
                if k_ep in seen_keys:
                    continue
                if k_ep in existing_map:
                    cur_it = existing_map[k_ep]
                    cur_it["has_ob_fvg_overlap"] = ep.has_ob_fvg_overlap
                    cur_it["dr_pos"] = ep.dr_pos
                    new_stack.append(cur_it)
                else:
                    touch_now = l_last_s <= ep.zone.upper and h_last_s >= ep.zone.lower
                    new_stack.append({
                        "zone": ep.zone,
                        "stage": "retest" if touch_now else "candidate",
                        "retest_at": s_last_time if touch_now else None,
                        "has_ob_fvg_overlap": ep.has_ob_fvg_overlap,
                        "dr_pos": ep.dr_pos,
                    })
                seen_keys.add(k_ep)
                if len(new_stack) >= L1_POI_STACK_SIZE:
                    break
            active_stack = new_stack[:L1_POI_STACK_SIZE]
        s_sub = cached_s_sub

        row_t = t_df.iloc[i]
        o_t, h_t, l_t, c_t = float(row_t["open"]), float(row_t["high"]), float(row_t["low"]), float(row_t["close"])
        cur_atr = float(t_atr_arr[i])
        tol_inv = L1_RETEST_BREATHING_ATR * cur_atr if (math.isfinite(cur_atr) and cur_atr > 0) else 0.0
        can_trigger_update = s_last_open is None or bar_open >= s_last_open + s_dt
        surviving: list[dict[str, Any]] = []
        for it in active_stack:
            z = it["zone"]
            if bar_open > pd.Timestamp(z.formed_at):
                if can_trigger_update and trigger_invalidation and (
                    (z.side == "buy" and c_t < z.lower - tol_inv)
                    or (z.side == "sell" and c_t > z.upper + tol_inv)
                ):
                    continue
                if (
                    it["stage"] == "retest"
                    and it["retest_at"] is not None
                    and bar_close > it["retest_at"]
                    and math.isfinite(cur_atr)
                    and cur_atr > 0
                ):
                    run_atr = (c_t - z.upper) / cur_atr if z.side == "buy" else (z.lower - c_t) / cur_atr
                    if run_atr > L1_EXPIRE_RUNAWAY_ATR:
                        continue
                if can_trigger_update and it["stage"] == "candidate" and l_t <= z.upper and h_t >= z.lower:
                    it["stage"] = "retest"
                    it["retest_at"] = bar_open
            surviving.append(it)
        active_stack = surviving

        if bar_close < start_utc:
            continue
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        if not math.isfinite(cur_atr) or cur_atr <= 0 or not active_stack:
            continue
        if _check_pit_news_blackout(symbol, bar_close, news_windows_msc) or _in_rollover(bar_close):
            continue
        if not in_session_window(
            int(bar_close.hour),
            london_ny_only=london_ny_only,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        ):
            continue
        if align_setup and cached_setup_struct != bias:
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_arr[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_arr[idx_m - 1])
                m_e = float(m_e21_arr[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if bias == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue

        retested_setups = []
        for it in active_stack:
            z = it["zone"]
            if allowed_kinds is not None and z.kind not in allowed_kinds:
                continue
            if not (
                it["stage"] == "retest"
                and z.side == bias
                and it["retest_at"] is not None
                and bar_close > it["retest_at"]
                and not ((z.side == "buy" and c_t < z.lower) or (z.side == "sell" and c_t > z.upper))
            ):
                continue
            chase_atr = (c_t - z.upper) / cur_atr if z.side == "buy" else (z.lower - c_t) / cur_atr
            if chase_atr > max_chase:
                continue
            retested_setups.append(it)

        if not retested_setups:
            continue
        retested_setups.sort(key=lambda s: (not s["has_ob_fvg_overlap"], s["dr_pos"] if bias == "buy" else -s["dr_pos"]))
        chosen_it = retested_setups[0]
        z_sel: SMCZone = chosen_it["zone"]

        body_atr = abs(c_t - o_t) / cur_atr
        dir_candle_ok = (c_t > o_t) if z_sel.side == "buy" else (c_t < o_t)
        if not L1_ALLOW_SFP_WITHOUT_MSS and (not dir_candle_ok or body_atr + 1e-9 < disp_mult or body_atr > max_mss_body):
            continue

        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        has_mss = has_mss_displacement(t_sub, z_sel.side, displacement_atr=disp_mult, swing_window=swing_left)
        mss_ok = has_mss and (body_atr <= max_mss_body)

        has_sfp = False
        if L1_ALLOW_SFP_WITHOUT_MSS and not mss_ok:
            sfp_res = check_sfp_sweep_trigger(
                t_sub, swing_left=swing_left, max_penetration_atr=LIVE_SFP_TRIGGER[0], min_wick_body_ratio=LIVE_SFP_TRIGGER[1]
            )
            sfp_dir = (c_t >= o_t) if z_sel.side == "buy" else (c_t <= o_t)
            sfp_near = (l_t <= z_sel.upper + L1_SFP_NEAR_POI_ATR * cur_atr) if z_sel.side == "buy" else (h_t >= z_sel.lower - L1_SFP_NEAR_POI_ATR * cur_atr)
            has_sfp = bool(sfp_res.is_sweep and sfp_res.side == z_sel.side and sfp_dir and sfp_near)

        if not (mss_ok or has_sfp):
            continue

        entry, fill_msc, _ = stream.resolve_entry(z_sel.side, bar_close, c_t)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, "L1", z_sel.side, entry, z_sel, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=True, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        pit_walls_l1 = _get_pit_external_pools(symbol, bar_close, s_sub)
        if liquidity_context.check_htf_wall_room_gate(
            symbol, z_sel.side, Decimal(str(entry)), Decimal(str(risk)), min_room_rr=Decimal("0.6"), htf_frame=s_sub, external_pools=pit_walls_l1
        ):
            continue

        trap_code, trap_reason = check_smart_antitrap_shield(
            symbol, z_sel.side, "L1", t_sub,
            confirm_time=bar_close, has_mss=bool(has_mss), active_zone=z_sel,
            setup_frame=s_sub, planned_stop=float(sl), swing_left=swing_left, intact_obs=cached_obs,
        )
        if trap_code and trap_reason:
            continue

        if stream.is_entry_spread_blocked(bar_close, risk):
            continue
        vol = _estimate_position_volume(symbol, z_sel.side, entry, sl, live_cent_mode=live_cent_mode, at_utc=bar_close)
        opp_walls = _opposing_macro_walls(symbol, z_sel.side, s_sub, at_utc=bar_close)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, z_sel.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        active_stack = [it for it in active_stack if it is not chosen_it]
        trades.append(
            SimTrade(
                symbol=symbol, flow_id="L1", entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=z_sel.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=z_sel.kind, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def backtest_smc_poi_stack_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
    disp_mult: float = 0.55,
    buf_mult: float = 0.70,
    primary_rr: float = PRIMARY_RR,
    max_chase: float = L1_MAX_CHASE_ATR,
    max_mss_body: float = L1_MAX_MSS_BODY_ATR,
    retest_win: int = 12,
    ob_only: bool = False,
    composite_poi: bool = False,
    enable_fvg_inducement_shield: bool = True,
    weekend_require_mss: bool | None = None,
    trigger_invalidation: bool = False,
    london_ny_only: bool = False,
    asia_weekend_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = False,
    max_macro_e21_counter_atr: float | None = None,
    min_opposing_htf_ob_room_r: float | None = None,
    same_side_sl_cooldown_hours: float = 0.0,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    eff_sl_tp_ov = _ensure_dol_htf_overrides(frames, sl_tp_overrides)

    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_arr = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    eff_macro_left = int(macro_swing_left or swing_left)
    retest_bars = max(1, int(retest_win))

    i0 = max(30, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None, pd.DataFrame, pd.DataFrame, list[Any], list[SMCZone]] = (
        -1,
        None,
        pd.DataFrame(),
        pd.DataFrame(),
        [],
        [],
    )
    cached_s_bias_key: tuple[int, str | None] = (-1, None)

    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue

        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue

        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue

        if cached_m[0] != idx_m:
            m_sub_b = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            cached_m = (idx_m, determine_structure_bias(m_sub_b, left=eff_macro_left))
        macro_bias = cached_m[1]
        if macro_bias is None:
            continue

        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_arr[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_arr[idx_m - 1])
                m_e = float(m_e21_arr[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if macro_bias == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue

        if cached_s_bias_key != (idx_s, macro_bias):
            s_sub_full = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            s_win = s_sub_full.tail(80).reset_index(drop=True)
            s_bias = determine_structure_bias(s_win, left=swing_left)
            if align_setup and s_bias != macro_bias:
                picked_eps: list[Any] = []
                intact_obs: list[SMCZone] = []
            else:
                is_counter_local = bool(s_bias is not None and s_bias != macro_bias)
                enriched = [
                    ep
                    for ep in find_institutional_pois(
                        s_win,
                        macro_bias,
                        left=swing_left,
                        strong_ob_only=True,
                        composite_poi=bool(composite_poi),
                        max_prior_touches=L1_MAX_PRIOR_TOUCHES,
                        reject_deep_mitigated=L1_REJECT_DEEP_MITIGATED,
                        is_counter_local=is_counter_local,
                        discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
                    )
                    if (not ob_only or ep.zone.kind == "order_block")
                    and (not enable_fvg_inducement_shield or ep.zone.kind != "fvg" or ep.has_ob_fvg_overlap)
                ]
                enriched_sorted = sorted(enriched, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
                picked_eps = enriched_sorted[:L1_POI_STACK_SIZE]
                if len(enriched_sorted) > L1_POI_STACK_SIZE:
                    extreme_ep = min(
                        enriched_sorted,
                        key=lambda ep: ep.zone.lower if macro_bias == "buy" else -ep.zone.upper,
                    )
                    if extreme_ep not in picked_eps:
                        picked_eps[-1] = extreme_ep
                intact_obs = find_order_blocks(s_win, macro_bias, left=swing_left) if not s_win.empty else []
            cached_s = (idx_s, s_bias, s_sub_full, s_win, picked_eps, intact_obs)
            cached_s_bias_key = (idx_s, macro_bias)

        _, s_bias, s_sub, setup_win, picked_eps, intact_obs = cached_s
        if align_setup and s_bias != macro_bias:
            continue
        if not picked_eps:
            continue

        row_i = t_df.iloc[i]
        last_o, last_c = float(row_i["open"]), float(row_i["close"])
        body_atr_i = abs(last_c - last_o) / cur_atr
        dir_ok_i = (last_c > last_o) if macro_bias == "buy" else (last_c < last_o)
        if not dir_ok_i or body_atr_i + 1e-9 < disp_mult or body_atr_i > max_mss_body:
            continue

        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        tol_inv = L1_RETEST_BREATHING_ATR * cur_atr
        s_ts_arr = pd.to_datetime(s_sub["datetime"], utc=True)
        s_cl_arr = s_sub["close"].to_numpy(float)
        t_ts_arr = pd.to_datetime(t_sub["datetime"], utc=True)
        t_cl_arr = t_sub["close"].to_numpy(float)

        alive_zones: list[SMCZone] = []
        for ep in picked_eps:
            cz = ep.zone
            z_ready = pd.to_datetime(cz.effective_confirmed_at, utc=True) + s_dt
            s_mask = s_ts_arr >= z_ready
            broken = False
            if s_mask.any():
                s_closes = s_cl_arr[s_mask.to_numpy()]
                if (cz.side == "buy" and (s_closes < cz.lower - tol_inv).any()) or (
                    cz.side == "sell" and (s_closes > cz.upper + tol_inv).any()
                ):
                    broken = True
            if not broken and trigger_invalidation:
                t_mask = t_ts_arr >= z_ready
                if t_mask.any():
                    t_closes = t_cl_arr[t_mask.to_numpy()]
                    if (cz.side == "buy" and (t_closes < cz.lower - tol_inv).any()) or (
                        cz.side == "sell" and (t_closes > cz.upper + tol_inv).any()
                    ):
                        broken = True
            if not broken:
                alive_zones.append(cz)

        if not alive_zones:
            continue

        rec_start = max(0, len(t_sub) - retest_bars)
        rec_ts = t_ts_arr.iloc[rec_start:]
        rec_lo = t_sub["low"].to_numpy(dtype=float)[rec_start:]
        rec_hi = t_sub["high"].to_numpy(dtype=float)[rec_start:]
        retested_zone: SMCZone | None = None
        for cz in alive_zones:
            z_ready = pd.to_datetime(cz.effective_confirmed_at, utc=True) + s_dt
            hit_mask = (rec_ts >= z_ready).to_numpy(dtype=bool) & (rec_lo <= cz.upper) & (rec_hi >= cz.lower)
            if hit_mask.any():
                retested_zone = cz
                break

        if retested_zone is None:
            continue

        has_mss = has_mss_displacement(
            t_sub.tail(45).reset_index(drop=True),
            retested_zone.side,
            displacement_atr=disp_mult,
            swing_window=swing_left,
        )
        if not has_mss:
            continue

        chase = (
            (last_c - retested_zone.upper) / cur_atr
            if retested_zone.side == "buy"
            else (retested_zone.lower - last_c) / cur_atr
        )
        if chase > max_chase or body_atr_i > max_mss_body:
            continue
        if same_side_sl_cooldown_hours > 0 and retested_zone.side in last_sl_by_side:
            if (bc - last_sl_by_side[retested_zone.side]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue

        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue

        entry, fill_msc, _ = stream.resolve_entry(retested_zone.side, bc, last_c)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol,
            flow_id,
            retested_zone.side,
            entry,
            retested_zone,
            t_sub,
            s_sub,
            m_sub,
            trig_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            swing_left=swing_left,
            buf_mult=buf_mult,
            primary_rr=primary_rr,
            use_select_target=False,
            adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        trap_code, trap_reason = check_smart_antitrap_shield(
            symbol,
            retested_zone.side,
            "L1",
            t_sub,
            confirm_time=bc,
            has_mss=True,
            active_zone=retested_zone,
            setup_frame=s_sub,
            planned_stop=float(sl),
            swing_left=swing_left,
            intact_obs=intact_obs or None,
            enable_fvg_inducement_shield=enable_fvg_inducement_shield,
            weekend_require_mss=weekend_require_mss,
        )
        if trap_code and trap_reason:
            continue

        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub,
            s_sub,
            m_ctx,
            poi_kind="smc_poi_stack",
            side=retested_zone.side,
            trig_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue

        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            retested_zone.side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue

        if stream.is_entry_spread_blocked(bc, risk):
            continue
        vol = _estimate_position_volume(symbol, retested_zone.side, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, retested_zone.side, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol,
            stream,
            fill_msc,
            retested_zone.side,
            entry,
            sl,
            tp,
            risk,
            vol,
            momentum_df=f15_sorted,
            momentum_close_msc=f15_msc,
            opposing_walls=opp_walls,
            news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol,
                flow_id=flow_id,
                entry_utc=bc,
                exit_utc=sim["exit_utc"],
                side=retested_zone.side,
                entry=entry,
                sl=sl,
                final_sl=sim["final_sl"],
                tp=tp,
                final_tp=sim["final_tp"],
                exit_px=sim["exit_px"],
                risk=risk,
                volume=float(vol),
                outcome=sim["outcome"],
                r_mult=sim["r_mult"],
                note=retested_zone.kind,
                lifecycle_note=sim["lifecycle_note"],
                tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[retested_zone.side] = sim["exit_utc"]
    return trades


def backtest_ict_2022_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 3,
    macro_swing_left: int | None = None,
    buf_mult: float = 0.50,
    primary_rr: float = 1.80,
    max_chase: float = 2.5,
    max_mss_body: float = 1.65,
    london_ny_only: bool = True,
    asia_weekend_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = False,
    max_macro_e21_counter_atr: float | None = None,
    min_opposing_htf_ob_room_r: float | None = None,
    same_side_sl_cooldown_hours: float = 0.0,
    live_cent_mode: bool = False,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    eff_sl_tp_ov_ict = _ensure_dol_htf_overrides(frames, sl_tp_overrides)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_ict = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_ict = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_ict = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )

    i0 = max(30, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    seen_zones: set[tuple[str, pd.Timestamp]] = set()
    m_swing_left = int(macro_swing_left) if macro_swing_left is not None else int(swing_left)

    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=m_swing_left))
        mb = cached_m[1]
        if mb is None:
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_ict[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_ict[idx_m - 1])
                m_e = float(m_e21_ict[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if mb == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue
        if align_setup:
            if cached_s[0] != idx_s:
                cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
            if cached_s[1] != mb:
                continue
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        zones = find_ict_2022_zones(t_sub, s_sub, mb, swing_left=swing_left)
        if not zones:
            continue
        z = zones[-1]
        z_key = (z.side, pd.Timestamp(z.formed_at))
        if z_key in seen_zones:
            continue
        last_c = float(t_sub.iloc[-1]["close"])
        last_o = float(t_sub.iloc[-1]["open"])
        chase = (last_c - z.upper) / cur_atr if z.side == "buy" else (z.lower - last_c) / cur_atr
        if chase > max_chase or abs(last_c - last_o) / cur_atr > max_mss_body:
            continue
        if same_side_sl_cooldown_hours > 0 and z.side in last_sl_by_side:
            if (bc - last_sl_by_side[z.side]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue
        entry, fill_msc, _ = stream.resolve_entry(z.side, bc, last_c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, z.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov_ict,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="ict_2022", side=z.side,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            z.side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        if stream.is_entry_spread_blocked(bc, risk):
            continue
        if len(seen_zones) >= 512:
            seen_zones.clear()
        seen_zones.add(z_key)
        vol = _estimate_position_volume(symbol, z.side, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, z.side, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, z.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=z.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note="ict_2022", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[z.side] = sim["exit_utc"]
    return trades


def backtest_silver_bullet_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
    disp_mult: float = 0.45,
    buf_mult: float = 0.55,
    primary_rr: float = 1.60,
    max_chase: float = 2.0,
    max_mss_body: float = 1.65,
    london_ny_only: bool = True,
    asia_weekend_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = False,
    max_macro_e21_counter_atr: float | None = None,
    min_opposing_htf_ob_room_r: float | None = None,
    same_side_sl_cooldown_hours: float = 0.0,
    live_cent_mode: bool = False,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    eff_sl_tp_ov_sb = _ensure_dol_htf_overrides(frames, sl_tp_overrides)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_sb = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_sb = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_sb = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )

    i0 = max(30, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    seen_zones: set[tuple[str, pd.Timestamp]] = set()
    used_windows: set[tuple[int, str]] = set()
    m_swing_left = int(macro_swing_left) if macro_swing_left is not None else int(swing_left)

    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row_i = t_df.iloc[i]
        last_o, last_c = float(row_i["open"]), float(row_i["close"])
        body_atr_i = abs(last_c - last_o) / cur_atr
        if body_atr_i + 1e-9 < disp_mult or body_atr_i > max_mss_body:
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=m_swing_left))
        mb = cached_m[1]
        if mb is None:
            continue
        if (mb == "buy" and last_c <= last_o) or (mb == "sell" and last_c >= last_o):
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_sb[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_sb[idx_m - 1])
                m_e = float(m_e21_sb[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if mb == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue
        if align_setup:
            if cached_s[0] != idx_s:
                cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
            if cached_s[1] != mb:
                continue
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        zones, kz, day_id = find_silver_bullet_zones(
            t_sub,
            s_sub,
            mb,
            bar_close_utc=bc,
            trigger_delta=t_dt,
            swing_left=swing_left,
            disp_mult=disp_mult,
        )
        if kz is None or not zones or (day_id, kz) in used_windows:
            continue
        z = zones[-1]
        z_key = (z.side, pd.Timestamp(z.formed_at))
        if z_key in seen_zones:
            continue
        chase = (last_c - z.upper) / cur_atr if z.side == "buy" else (z.lower - last_c) / cur_atr
        if chase > max_chase or body_atr_i > max_mss_body:
            continue
        if same_side_sl_cooldown_hours > 0 and z.side in last_sl_by_side:
            if (bc - last_sl_by_side[z.side]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue
        entry, fill_msc, _ = stream.resolve_entry(z.side, bc, last_c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, z.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov_sb,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="silver_bullet", side=z.side,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            z.side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        if stream.is_entry_spread_blocked(bc, risk):
            continue
        if len(seen_zones) >= 512:
            seen_zones.clear()
        if len(used_windows) >= 512:
            used_windows.clear()
        seen_zones.add(z_key)
        used_windows.add((day_id, kz))
        vol = _estimate_position_volume(symbol, z.side, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, z.side, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, z.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=z.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"silver_bullet_{kz.lower()}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[z.side] = sim["exit_utc"]
    return trades


def backtest_experimental_poi_flow(
    symbol: str,
    flow_id: str,
    poi_kind: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
    disp_mult: float = 0.50,
    buf_mult: float = 0.55,
    primary_rr: float = PRIMARY_RR,
    max_chase: float = L1_MAX_CHASE_ATR,
    max_mss_body: float = L1_MAX_MSS_BODY_ATR,
    zone_ttl_bars: int = 48,
    retest_win: int = 12,
    london_ny_only: bool = False,
    asia_weekend_only: bool = False,
    trigger_invalidation: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = False,
    max_macro_e21_counter_atr: float | None = None,
    min_opposing_htf_ob_room_r: float | None = None,
    same_side_sl_cooldown_hours: float = 0.0,
    live_cent_mode: bool = False,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    eff_sl_tp_ov_poi = _ensure_dol_htf_overrides(frames, sl_tp_overrides)

    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_poi = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_poi = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_poi = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    eff_macro_left = int(macro_swing_left or swing_left)

    i0 = max(30, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s_zones: tuple[int, str | None, str | None, list[SMCZone]] = (-1, None, None, [])
    seen_ote_zones: set[tuple[str, pd.Timestamp]] = set()

    for i in range(i0, len(t_df)):
        bar_close = t_cls.iloc[i]
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        if not in_session_window(
            int(bar_close.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bar_close.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        ):
            continue
        if _in_rollover(bar_close):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bar_close, news_windows_msc):
            continue

        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            m_sub_b = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            cached_m = (idx_m, determine_structure_bias(m_sub_b, left=eff_macro_left))
        bias = cached_m[1]
        if bias is None:
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_poi[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_poi[idx_m - 1])
                m_e = float(m_e21_poi[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if bias == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue
        s_sub = s_df.iloc[max(0, idx_s - 300) : idx_s].reset_index(drop=True)
        if cached_s_zones[0] != idx_s or cached_s_zones[1] != bias:
            s_bias = determine_structure_bias(s_sub.tail(80).reset_index(drop=True), left=swing_left) if align_setup else bias
            z_list = detect_poi_zones_by_kind(s_sub, bias, poi_kind, left=swing_left) if (not align_setup or s_bias == bias) else []
            cached_s_zones = (idx_s, bias, s_bias, z_list)
        if align_setup and cached_s_zones[2] != bias:
            continue
        zones = cached_s_zones[3]
        if not zones:
            continue

        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row_i = t_df.iloc[i]
        last_o, last_c = float(row_i["open"]), float(row_i["close"])
        body_atr_i = abs(last_c - last_o) / cur_atr
        dir_ok_i = (last_c > last_o) if bias == "buy" else (last_c < last_o)
        if not dir_ok_i or body_atr_i + 1e-9 < disp_mult or body_atr_i > max_mss_body:
            continue

        bar_open = pd.to_datetime(row_i["datetime"], utc=True)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        zone_ttl = s_dt * zone_ttl_bars
        valid = [
            z for z in zones
            if (pd.to_datetime(z.effective_confirmed_at, utc=True) + s_dt) <= bar_open
            and (bar_open - (pd.to_datetime(z.effective_confirmed_at, utc=True) + s_dt)) <= zone_ttl
            and (poi_kind != "ote_confluence" or (z.side, pd.Timestamp(z.formed_at)) not in seen_ote_zones)
        ]
        if not valid:
            continue

        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        s_ts = pd.to_datetime(s_sub["datetime"], utc=True)
        s_cl = s_sub["close"].to_numpy(float)
        t_ts = pd.to_datetime(t_sub["datetime"], utc=True)
        t_cl = t_sub["close"].to_numpy(float)
        alive = []
        for cz in valid:
            zr = pd.to_datetime(cz.effective_confirmed_at, utc=True) + s_dt
            sm = s_ts >= zr
            if sm.any():
                sc = s_cl[sm.to_numpy()]
                if (cz.side == "buy" and (sc < cz.lower).any()) or (cz.side == "sell" and (sc > cz.upper).any()):
                    continue
            tm = t_ts >= zr
            if tm.any():
                tc = t_cl[tm.to_numpy()]
                if (cz.side == "buy" and (tc < cz.lower).any()) or (cz.side == "sell" and (tc > cz.upper).any()):
                    continue
            alive.append(cz)
        if not alive:
            continue

        z = alive[-1]
        z_start = pd.to_datetime(z.effective_confirmed_at, utc=True) + s_dt
        rw_start = max(0, len(t_sub) - retest_win)
        rw_ts = t_ts.iloc[rw_start:]
        rw_lo = t_sub["low"].to_numpy(dtype=float)[rw_start:]
        rw_hi = t_sub["high"].to_numpy(dtype=float)[rw_start:]
        if not bool(((rw_ts >= z_start).to_numpy(dtype=bool) & (rw_lo <= z.upper) & (rw_hi >= z.lower)).any()):
            continue

        if not has_mss_displacement(
            t_sub.tail(45).reset_index(drop=True), z.side, displacement_atr=disp_mult, swing_window=swing_left
        ):
            continue

        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        last_c, last_o = float(t_sub.iloc[-1]["close"]), float(t_sub.iloc[-1]["open"])
        chase = (last_c - z.upper) / cur_atr if z.side == "buy" else (z.lower - last_c) / cur_atr
        if chase > max_chase or abs(last_c - last_o) / cur_atr > max_mss_body:
            continue
        if same_side_sl_cooldown_hours > 0 and z.side in last_sl_by_side:
            if (bar_close - last_sl_by_side[z.side]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue

        entry, fill_msc, _ = stream.resolve_entry(z.side, bar_close, last_c)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, z.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov_poi,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        s_ctx = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub,
            s_ctx,
            m_ctx,
            poi_kind=poi_kind,
            side=z.side,
            trig_tf=trig_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bar_close,
            z.side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        if stream.is_entry_spread_blocked(bar_close, risk):
            continue
        if poi_kind == "ote_confluence":
            if len(seen_ote_zones) >= 512:
                seen_ote_zones.clear()
            seen_ote_zones.add((z.side, pd.Timestamp(z.formed_at)))
        vol = _estimate_position_volume(symbol, z.side, entry, sl, live_cent_mode=live_cent_mode, at_utc=bar_close)
        opp_walls = _opposing_macro_walls(symbol, z.side, s_sub, at_utc=bar_close)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, z.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=z.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=z.kind, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[z.side] = sim["exit_utc"]
    return trades


def backtest_sfp_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int,
    macro_swing_left: int | None = None,
    min_pen: float,
    max_pen: float,
    min_wick: float,
    eqh_tol: float,
    buf_mult: float,
    primary_rr: float = PRIMARY_RR,
    poi_kind: str = "sfp_sweep",
    allow_counter_setup: bool = True,
    min_pool_score: float = 0.0,
    exclude_htf_swing: bool = False,
    london_ny_only: bool = False,
    asia_weekend_only: bool = False,
    trigger_invalidation: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = False,
    max_macro_e21_counter_atr: float | None = None,
    min_opposing_htf_ob_room_r: float | None = None,
    max_macro_adx: float | None = None,
    max_setup_adx: float | None = None,
    htf_bias_tf: str | None = None,
    same_side_sl_cooldown_hours: float = 0.0,
    apply_antitrap_shield: bool = False,
    use_select_target: bool = True,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    htf_df = pd.DataFrame()
    htf_cls: list[pd.Timestamp] = []
    if htf_bias_tf:
        htf_raw = frames.get(htf_bias_tf, pd.DataFrame())
        if len(htf_raw) < 12 or htf_bias_tf not in TIMEFRAMES:
            return []
        htf_df = htf_raw.sort_values("datetime").reset_index(drop=True)
        htf_cls = (pd.to_datetime(htf_df["datetime"], utc=True) + TIMEFRAMES[htf_bias_tf]).tolist()

    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    eff_sl_tp_ov_sfp = _ensure_dol_htf_overrides(frames, sl_tp_overrides)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_open_utc = pd.to_datetime(t_df["datetime"], utc=True)
    t_cls = t_open_utc + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_sfp = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_sfp = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_sfp = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    m_adx_sfp = adx(m_df, 14).to_numpy(dtype=np.float64) if max_macro_adx is not None else np.empty(0, dtype=np.float64)
    s_adx_sfp = adx(s_df, 14).to_numpy(dtype=np.float64) if max_setup_adx is not None else np.empty(0, dtype=np.float64)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    eff_macro_left = int(macro_swing_left or swing_left)
    o_arr = t_df["open"].to_numpy(dtype=np.float64)
    h_arr = t_df["high"].to_numpy(dtype=np.float64)
    l_arr = t_df["low"].to_numpy(dtype=np.float64)
    c_arr = t_df["close"].to_numpy(dtype=np.float64)
    day_arr = (t_open_utc.dt.as_unit("ns").astype("int64") // 86_400_000_000_000).to_numpy(dtype=np.int64)
    hour_arr = t_open_utc.dt.hour.to_numpy(dtype=np.int8)

    n_bars = len(t_df)
    sw_low_mask = np.zeros(n_bars, dtype=bool)
    sw_high_mask = np.zeros(n_bars, dtype=bool)
    w_len = 2 * swing_left + 1
    if n_bars >= w_len:
        low_win = np.lib.stride_tricks.sliding_window_view(l_arr, w_len)
        high_win = np.lib.stride_tricks.sliding_window_view(h_arr, w_len)
        sw_low_mask[swing_left : n_bars - swing_left] = (l_arr[swing_left : n_bars - swing_left] <= low_win.min(axis=1))
        sw_high_mask[swing_left : n_bars - swing_left] = (h_arr[swing_left : n_bars - swing_left] >= high_win.max(axis=1))

    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    i0 = max(30, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    cached_m: tuple[int, str | None, pd.DataFrame, list[float], list[float]] = (-1, None, pd.DataFrame(), [], [])
    cached_s_ctx: tuple[tuple[int, int], str | None, str | None, list[Any], pd.DataFrame, list[float], list[float]] = (
        (-1, -1),
        None,
        None,
        [],
        pd.DataFrame(),
        [],
        [],
    )
    cached_htf_bias: tuple[int, str | None] = (-1, None)
    cached_htf_key: tuple[tuple[int, int], int] = ((-1, -1), -1)
    htf_buy_arr = np.empty(0, dtype=np.float64)
    htf_sell_arr = np.empty(0, dtype=np.float64)

    for i in range(i0, len(t_df)):
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        bar_close = t_cls.iloc[i]
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        if not in_session_window(
            int(bar_close.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bar_close.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        ):
            continue
        if _in_rollover(bar_close):
            continue

        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue
        if max_macro_adx is not None:
            if idx_m < 28:
                continue
            m_adx_v = float(m_adx_sfp[idx_m - 1])
            if not math.isfinite(m_adx_v) or m_adx_v > float(max_macro_adx):
                continue
        if max_setup_adx is not None:
            if idx_s < 28:
                continue
            s_adx_v = float(s_adx_sfp[idx_s - 1])
            if not math.isfinite(s_adx_v) or s_adx_v > float(max_setup_adx):
                continue

        if cached_m[0] != idx_m:
            m_sub_b = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            b_now = determine_structure_bias(m_sub_b, left=eff_macro_left)
            m_sw = confirmed_swings(m_sub_b, left=swing_left, right=swing_left)
            m_iso = pd.to_datetime(m_sub_b["datetime"], utc=True).dt.isocalendar()
            m_yw = m_iso["year"].to_numpy(int) * 100 + m_iso["week"].to_numpy(int)
            m_buys = [s.price for s in m_sw if s.kind == "low"] + m_sub_b.groupby(m_yw)["low"].min().tolist()
            m_sells = [s.price for s in m_sw if s.kind == "high"] + m_sub_b.groupby(m_yw)["high"].max().tolist()
            cached_m = (idx_m, b_now, m_sub_b, m_buys, m_sells)
        bias, m_sub = cached_m[1], cached_m[2]
        if bias is None:
            continue
        if htf_bias_tf:
            idx_hb = bisect.bisect_right(htf_cls, bar_close)
            if idx_hb < 12:
                continue
            if cached_htf_bias[0] != idx_hb:
                hb_sub = htf_df.iloc[max(0, idx_hb - 80) : idx_hb].reset_index(drop=True)
                cached_htf_bias = (idx_hb, determine_structure_bias(hb_sub, left=swing_left))
            hb_val = cached_htf_bias[1]
            if hb_val in ("buy", "sell") and hb_val != bias:
                continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_sfp[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_sfp[idx_m - 1])
                m_e = float(m_e21_sfp[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if bias == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue

        o_l, h_l, l_l, c_l = o_arr[i], h_arr[i], l_arr[i], c_arr[i]
        if bias == "buy":
            lo_p = l_l + min_pen * cur_atr
            hi_p = min(c_l - 1e-9, l_l + max_pen * cur_atr)
        else:
            lo_p = max(c_l + 1e-9, h_l - max_pen * cur_atr)
            hi_p = h_l - min_pen * cur_atr
        if lo_p > hi_p:
            continue
        rng_l = max(h_l - l_l, 1e-9)
        body_l = max(abs(c_l - o_l), 1e-9)
        rej_w = (min(o_l, c_l) - l_l) if bias == "buy" else (h_l - max(o_l, c_l))
        if rej_w <= 0 or ((rej_w / body_l) < min_wick and (rej_w / rng_l) < 0.35):
            continue

        s_cache_k = (idx_s, _pit_external_pool_cache_bucket(symbol, bar_close))
        if cached_s_ctx[0] != s_cache_k:
            s_sub_b = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            sb_now = determine_structure_bias(s_sub_b.tail(80).reset_index(drop=True), left=swing_left)
            sb_60 = determine_structure_bias(s_sub_b.tail(60).reset_index(drop=True), left=swing_left)
            ext_now = _get_pit_external_pools(symbol, t_cls.iloc[i], s_sub_b)
            s_sw = confirmed_swings(s_sub_b, left=swing_left, right=swing_left)
            s_iso = pd.to_datetime(s_sub_b["datetime"], utc=True).dt.isocalendar()
            s_yw = s_iso["year"].to_numpy(int) * 100 + s_iso["week"].to_numpy(int)
            s_buys = [s.price for s in s_sw if s.kind == "low"] + [p.price for p in ext_now if p.side == "buy"] + s_sub_b.groupby(s_yw)["low"].min().tolist()
            s_sells = [s.price for s in s_sw if s.kind == "high"] + [p.price for p in ext_now if p.side == "sell"] + s_sub_b.groupby(s_yw)["high"].max().tolist()
            cached_s_ctx = (s_cache_k, sb_now, sb_60, ext_now, s_sub_b, s_buys, s_sells)
        sb_cached, sb_60_cached, ext_pools, s_sub = cached_s_ctx[1], cached_s_ctx[2], cached_s_ctx[3], cached_s_ctx[4]
        if align_setup and sb_cached != bias:
            continue
        if cached_htf_key != (s_cache_k, idx_m):
            htf_buy_arr = np.sort(np.unique(np.asarray(cached_m[3] + cached_s_ctx[5], dtype=np.float64)))
            htf_sell_arr = np.sort(np.unique(np.asarray(cached_m[4] + cached_s_ctx[6], dtype=np.float64)))
            cached_htf_key = (s_cache_k, idx_m)

        is_cnt_s = bool(sb_60_cached is not None and sb_60_cached != bias)
        dir_ok_s = (c_l > o_l) if bias == "buy" else (c_l < o_l)
        if is_cnt_s and ((not allow_counter_setup) or (not dir_ok_s)):
            continue

        cand_arr = htf_buy_arr if bias == "buy" else htf_sell_arr
        j_cand = int(np.searchsorted(cand_arr, lo_p, side="left"))
        hit_cand = (j_cand < len(cand_arr) and cand_arr[j_cand] <= hi_p)
        if not hit_cand:
            i_start = max(0, i - 299)
            i_sw_end = max(i_start, i - swing_left + 1)
            sw_px = l_arr[i_start:i_sw_end][sw_low_mask[i_start:i_sw_end]] if bias == "buy" else h_arr[i_start:i_sw_end][sw_high_mask[i_start:i_sw_end]]
            if len(sw_px) >= 2:
                tol_m = (eqh_tol + 0.05) * cur_atr
                in_rng = sw_px[(sw_px >= lo_p - tol_m) & (sw_px <= hi_p + tol_m)]
                if len(in_rng) > 0:
                    if any(int(np.sum(np.abs(sw_px - px) <= tol_m)) >= 2 for px in in_rng):
                        hit_cand = True
        if not hit_cand:
            i_start = max(0, i - 299)
            p_days = day_arr[i_start:i]
            p_hrs = hour_arr[i_start:i]
            cur_d = day_arr[i]
            cur_h = hour_arr[i]
            sess_lvls: list[float] = []
            u_days, u_cnts = np.unique(p_days, return_counts=True)
            valid_prev = u_days[(u_days < cur_d) & (u_cnts >= 8)]
            if len(valid_prev) > 0:
                pd_d = valid_prev[-1]
                pd_mask = (p_days == pd_d)
                sess_lvls.append(float(l_arr[i_start:i][pd_mask].min() if bias == "buy" else h_arr[i_start:i][pd_mask].max()))
                ny_m = pd_mask & (p_hrs >= 12) & (p_hrs < 21)
                if int(ny_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][ny_m].min() if bias == "buy" else h_arr[i_start:i][ny_m].max()))
            td_mask = (p_days == cur_d)
            if cur_h >= 7:
                as_m = td_mask & (p_hrs < 7)
                if int(as_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][as_m].min() if bias == "buy" else h_arr[i_start:i][as_m].max()))
            if cur_h >= 12:
                ln_m = td_mask & (p_hrs >= 7) & (p_hrs < 12)
                if int(ln_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][ln_m].min() if bias == "buy" else h_arr[i_start:i][ln_m].max()))
            hit_cand = any(lo_p <= px <= hi_p for px in sess_lvls)
        if not hit_cand:
            continue

        if live_cent_mode and _check_pit_news_blackout(symbol, bar_close, news_windows_msc):
            continue

        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        if len(t_sub) < 20:
            continue

        last_c = c_l
        req_score, guard_note = _get_pit_effective_min_pool_score(symbol, last_c, bar_close)
        if min_pool_score > 0:
            if use_select_target and flow_id in ("L2", "X5", "E1"):
                req_score = max(float(min_pool_score), float(req_score) if guard_note else 0.0)
            elif min_pool_score > req_score:
                req_score = float(min_pool_score)

        sfp = find_standalone_sfp_sweep(
            frame_trigger=t_sub,
            bias=bias,
            setup_frame=s_sub,
            macro_frame=m_sub,
            swing_left=swing_left,
            max_penetration_atr=max_pen,
            min_wick_body_ratio=min_wick,
            eqh_tolerance_atr=eqh_tol,
            min_pool_score=req_score,
            external_pools=ext_pools,
            min_penetration_atr=min_pen,
            allow_counter_setup=allow_counter_setup,
        )
        if not sfp.is_sweep or not sfp.swept_swing or sfp.side != bias:
            continue
        if exclude_htf_swing and sfp.liquidity_pool and "HTF Swing" in (sfp.liquidity_pool.name or ""):
            continue
        if same_side_sl_cooldown_hours > 0 and sfp.side in last_sl_by_side:
            if (bar_close - last_sl_by_side[sfp.side]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue

        z = SMCZone(
            lower=sfp.sweep_price if sfp.side == "buy" else sfp.swept_swing.price,
            upper=sfp.swept_swing.price if sfp.side == "buy" else sfp.sweep_price,
            side=sfp.side,
            kind="sfp_sweep",
            formed_at=pd.Timestamp(t_sub.iloc[-1]["datetime"]),
        )
        opp_tp = float(sfp.target_swing.price) if (sfp.target_swing is not None and sfp.target_swing.price > 0) else None
        entry, fill_msc, _ = stream.resolve_entry(sfp.side, bar_close, last_c)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, sfp.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            cand_opp_tp=opp_tp, use_select_target=use_select_target, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov_sfp,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        if apply_antitrap_shield:
            trap_code, trap_reason = check_smart_antitrap_shield(
                symbol, sfp.side, flow_id, t_sub,
                confirm_time=bar_close, has_mss=False, active_zone=None,
                setup_frame=s_sub, planned_stop=float(sl), swing_left=swing_left,
            )
            if trap_code and trap_reason:
                continue

        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind=poi_kind, side=sfp.side,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bar_close,
            sfp.side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue

        if stream.is_entry_spread_blocked(bar_close, risk):
            continue
        vol = _estimate_position_volume(symbol, sfp.side, entry, sl, live_cent_mode=live_cent_mode, at_utc=bar_close)
        opp_walls = _opposing_macro_walls(symbol, sfp.side, s_sub, at_utc=bar_close)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, sfp.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        pool_lbl = sfp.liquidity_pool.name if sfp.liquidity_pool else "swing"
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=sfp.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=pool_lbl, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[sfp.side] = sim["exit_utc"]
    return trades


def backtest_ema_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
    disp_mult: float = 0.45,
    max_body_mult: float = 1.80,
    buf_mult: float = 0.55,
    primary_rr: float = PRIMARY_RR,
    london_ny_only: bool = True,
    asia_weekend_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = True,
    max_macro_e21_counter_atr: float | None = None,
    min_opposing_htf_ob_room_r: float | None = None,
    same_side_sl_cooldown_hours: float = 0.0,
    late_session_start_utc: int | None = None,
    late_session_max_setup_e21_stretch_atr: float | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 55 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    eff_sl_tp_ov_ema = _ensure_dol_htf_overrides(frames, sl_tp_overrides)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)

    ema21_s = t_df["close"].astype(float).ewm(span=21, adjust=False).mean()
    ema50_s = t_df["close"].astype(float).ewm(span=50, adjust=False).mean()
    t_atr_s = atr(t_df, 14)
    m_e21_ema = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_ema = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_ema = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    eff_macro_left = int(macro_swing_left or swing_left)

    i0 = max(55, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        cur_atr = float(t_atr_s.iloc[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row, prev = t_df.iloc[i], t_df.iloc[i - 1]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        body = abs(c - o)
        if not (disp_mult * cur_atr <= body <= max_body_mult * cur_atr):
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=eff_macro_left))
        if cached_s[0] != idx_s:
            cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
        mb, sb = cached_m[1], cached_s[1]
        if mb is None or (align_setup and sb != mb):
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_ema[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_ema[idx_m - 1])
                m_e = float(m_e21_ema[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if mb == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        e21, e50, prev_e21 = float(ema21_s.iloc[i]), float(ema50_s.iloc[i]), float(ema21_s.iloc[i - 1])
        if mb == "buy":
            touched = (l <= e21 + 0.15 * cur_atr) or (float(prev["low"]) <= prev_e21 + 0.15 * cur_atr)
            ok = e21 > e50 and touched and c > o and c > e21
        else:
            touched = (h >= e21 - 0.15 * cur_atr) or (float(prev["high"]) >= prev_e21 - 0.15 * cur_atr)
            ok = e21 < e50 and touched and c < o and c < e21
        if not ok:
            continue
        late_blocked, _ = check_late_session_setup_e21_exhaustion(
            s_sub,
            c,
            mb,
            bc,
            late_session_start_utc,
            late_session_max_setup_e21_stretch_atr,
        )
        if late_blocked:
            continue
        if same_side_sl_cooldown_hours > 0 and mb in last_sl_by_side:
            if (bc - last_sl_by_side[mb]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue
        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=mb, kind="ema_pullback", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov_ema,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="ema_pullback", side=mb,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            mb,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        if stream.is_entry_spread_blocked(bc, risk):
            continue
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note="ema_pullback", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[mb] = sim["exit_utc"]
    return trades


def backtest_breakout_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
    lookback: int = 20,
    max_box_width_atr: float | None = None,
    disp_mult: float = 0.50,
    max_chase: float = 1.00,
    buf_mult: float = 0.55,
    primary_rr: float = PRIMARY_RR,
    london_ny_only: bool = True,
    asia_weekend_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    align_setup: bool = True,
    max_macro_e21_counter_atr: float | None = None,
    max_setup_e21_stretch_atr: float | None = None,
    min_opposing_htf_ob_room_r: float | None = None,
    same_side_sl_cooldown_hours: float = 0.0,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < lookback + 15 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    eff_sl_tp_ov_bo = _ensure_dol_htf_overrides(frames, sl_tp_overrides)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_s = atr(t_df, 14)
    s_e21_bo = (
        s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
        if max_setup_e21_stretch_atr is not None
        else np.empty(0, dtype=np.float64)
    )
    s_atr_bo = (
        atr(s_df, 14).to_numpy(dtype=np.float64)
        if max_setup_e21_stretch_atr is not None
        else np.empty(0, dtype=np.float64)
    )
    m_e21_bo = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_bo = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_bo = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    eff_macro_left = int(macro_swing_left or swing_left)

    i0 = max(lookback + 10, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        cur_atr = float(t_atr_s.iloc[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row = t_df.iloc[i]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        body = abs(c - o)
        if body < disp_mult * cur_atr:
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=eff_macro_left))
        mb = cached_m[1]
        if mb is None:
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_bo[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_bo[idx_m - 1])
                m_e = float(m_e21_bo[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if mb == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue
        if align_setup:
            if cached_s[0] != idx_s:
                cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
            if cached_s[1] != mb:
                continue
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        win = t_df.iloc[i - lookback : i]
        hi_box, lo_box = float(win["high"].max()), float(win["low"].min())
        if max_box_width_atr is not None and float(max_box_width_atr) > 0:
            if (hi_box - lo_box) > float(max_box_width_atr) * cur_atr:
                continue
        if max_setup_e21_stretch_atr is not None and idx_s >= 21:
            s_a = float(s_atr_bo[idx_s - 1])
            if math.isfinite(s_a) and s_a > 0:
                s_e = float(s_e21_bo[idx_s - 1])
                st_v = ((c - s_e) / s_a) if mb == "buy" else ((s_e - c) / s_a)
                if st_v > float(max_setup_e21_stretch_atr):
                    continue
        prev_c = float(t_df.iloc[i - 1]["close"])
        ok = (
            (mb == "buy" and prev_c <= hi_box and c > hi_box and c > o and (c - hi_box) <= max_chase * cur_atr)
            or (mb == "sell" and prev_c >= lo_box and c < lo_box and c < o and (lo_box - c) <= max_chase * cur_atr)
        )
        if not ok:
            continue
        if same_side_sl_cooldown_hours > 0 and mb in last_sl_by_side:
            if (bc - last_sl_by_side[mb]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue
        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=mb, kind="range_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov_bo,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="range_breakout", side=mb,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            mb,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        if stream.is_entry_spread_blocked(bc, risk):
            continue
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"bo_{lookback}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[mb] = sim["exit_utc"]
    return trades


def backtest_range_mean_reversion_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 3,
    macro_swing_left: int | None = None,
    buf_mult: float = 0.75,
    primary_rr: float = 1.4,
    max_macro_adx: float = 25.0,
    max_setup_adx: float = 32.0,
    bb_period: int = 20,
    bb_std: float = 2.0,
    min_setup_e21_stretch_atr: float = 1.2,
    d1_trend_align_adx: float | None = 25.0,
    rsi_period: int = 14,
    min_opposing_htf_ob_room_r: float | None = None,
    london_ny_only: bool = False,
    asia_weekend_only: bool = False,
    require_sweep_confirm: bool = False,
    sweep_lookback_bars: int = 4,
    same_side_sl_cooldown_hours: float = 0.0,
    trigger_invalidation: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    live_cent_mode: bool = False,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 65 or len(s_raw) < 30 or len(m_raw) < 30:
        return []
    eff_sl_tp_ov_rmr = _ensure_dol_htf_overrides(frames, sl_tp_overrides)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    d1_df = frames["1d"].sort_values("datetime").reset_index(drop=True) if "1d" in frames and not frames["1d"].empty else pd.DataFrame()
    t_dt = TIMEFRAMES[trig_tf]
    s_dt = TIMEFRAMES[setup_tf]
    m_dt = TIMEFRAMES[macro_tf]
    d1_dt = TIMEFRAMES["1d"]

    t_close = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    t_cls_msc = _series_to_epoch_msc(t_close)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    s_close = pd.to_datetime(s_df["datetime"], utc=True) + s_dt
    m_close = pd.to_datetime(m_df["datetime"], utc=True) + m_dt
    d1_close = pd.to_datetime(d1_df["datetime"], utc=True) + d1_dt if not d1_df.empty else pd.Series(dtype="datetime64[ns, UTC]")

    trades: list[SimTrade] = []
    in_pos_until = carry_busy_until if carry_busy_until is not None else pd.Timestamp.min.tz_localize("UTC")
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    s_idx = 0
    m_idx = 0
    d_idx = 0

    for i in range(60, len(t_df)):
        bc = t_close.iloc[i]
        if bc < start_utc or bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        while s_idx < len(s_close) and s_close.iloc[s_idx] <= bc:
            s_idx += 1
        while m_idx < len(m_close) and m_close.iloc[m_idx] <= bc:
            m_idx += 1
        while d_idx < len(d1_close) and d1_close.iloc[d_idx] <= bc:
            d_idx += 1
        if s_idx < 30 or m_idx < 30:
            continue

        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, s_idx - 250) : s_idx].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, m_idx - 250) : m_idx].reset_index(drop=True)
        d1_sub = d1_df.iloc[max(0, d_idx - 250) : d_idx].reset_index(drop=True) if d_idx > 0 else None

        side, z, _ = evaluate_range_mean_reversion_signal(
            trig_df=t_sub,
            setup_df=s_sub,
            macro_df=m_sub,
            d1_df=d1_sub,
            max_macro_adx=max_macro_adx,
            max_setup_adx=max_setup_adx,
            bb_period=bb_period,
            bb_std=bb_std,
            min_setup_e21_stretch_atr=min_setup_e21_stretch_atr,
            d1_trend_align_adx=d1_trend_align_adx,
            rsi_period=rsi_period,
            require_sweep_confirm=require_sweep_confirm,
            sweep_lookback_bars=sweep_lookback_bars,
        )
        if side is None or z is None:
            continue
        if same_side_sl_cooldown_hours > 0 and side in last_sl_by_side:
            if (bc - last_sl_by_side[side]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue

        c = float(t_sub.iloc[-1]["close"])
        entry, fill_msc, _ = stream.resolve_entry(side, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov_rmr,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        m_ctx = m_df.iloc[max(0, m_idx - 320) : m_idx].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="range_mean_reversion", side=side,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if stream.is_entry_spread_blocked(bc, risk):
            continue
        vol = _estimate_position_volume(symbol, side, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, side, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=z.kind, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[side] = sim["exit_utc"]
    return trades


def backtest_v_reversal_breakout_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    macro_swing_left: int | None = 3,
    lookback: int = 18,
    disp_mult: float = 0.50,
    max_chase: float = 1.20,
    buf_mult: float = 0.75,
    primary_rr: float = PRIMARY_RR,
    min_stretch_atr: float = 1.0,
    max_macro_e21_overshoot_atr: float | None = None,
    min_opposing_htf_ob_room_r: float | None = None,
    london_ny_only: bool = False,
    asia_weekend_only: bool = False,
    require_sweep_confirm: bool = False,
    sweep_lookback_bars: int = 4,
    same_side_sl_cooldown_hours: float = 0.0,
    trigger_invalidation: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < lookback + 15 or len(s_raw) < 25 or len(m_raw) < 25:
        return []
    eff_sl_tp_ov_vrev = _ensure_dol_htf_overrides(frames, sl_tp_overrides)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_s = atr(t_df, 14)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    s_close_arr = s_df["close"].to_numpy(dtype=np.float64)
    s_high_arr = s_df["high"].to_numpy(dtype=np.float64)
    s_low_arr = s_df["low"].to_numpy(dtype=np.float64)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    eff_macro_left = int(macro_swing_left or swing_left)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )

    i0 = max(lookback + 10, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        cur_atr = float(t_atr_s.iloc[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row = t_df.iloc[i]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        if abs(c - o) < disp_mult * cur_atr:
            continue
        idx_s = bisect.bisect_right(s_cls, bc)
        idx_m = bisect.bisect_right(m_cls, bc)
        if idx_s < 25 or idx_m < 25:
            continue
        if cached_s[0] != idx_s:
            cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
        side = cached_s[1]
        if side is None:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=eff_macro_left))
        if cached_m[1] == side:
            continue
        s_c = float(s_close_arr[idx_s - 1])
        s_e21 = float(s_e21_arr[idx_s - 1])
        if (side == "buy" and s_c <= s_e21) or (side == "sell" and s_c >= s_e21):
            continue
        if min_stretch_atr > 0.0 or max_macro_e21_overshoot_atr is not None:
            m_a = float(m_atr_arr[idx_m - 1])
            m_e = float(m_e21_arr[idx_m - 1])
            if not math.isfinite(m_a) or m_a <= 0:
                continue
            if min_stretch_atr > 0.0:
                if side == "buy":
                    stretch = (m_e - float(np.min(s_low_arr[max(0, idx_s - 24) : idx_s]))) / m_a
                else:
                    stretch = (float(np.max(s_high_arr[max(0, idx_s - 24) : idx_s])) - m_e) / m_a
                if stretch < min_stretch_atr:
                    continue
            if max_macro_e21_overshoot_atr is not None:
                ov_e21 = ((c - m_e) / m_a) if side == "buy" else ((m_e - c) / m_a)
                if ov_e21 > float(max_macro_e21_overshoot_atr):
                    continue

        win = t_df.iloc[i - lookback : i]
        hi_box, lo_box = float(win["high"].max()), float(win["low"].min())
        prev_c = float(t_df.iloc[i - 1]["close"])
        ok = (
            (side == "buy" and prev_c <= hi_box and c > hi_box and c > o and (c - hi_box) <= max_chase * cur_atr)
            or (side == "sell" and prev_c >= lo_box and c < lo_box and c < o and (lo_box - c) <= max_chase * cur_atr)
        )
        if not ok:
            continue
        if same_side_sl_cooldown_hours > 0 and side in last_sl_by_side:
            if (bc - last_sl_by_side[side]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue

        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=side, kind="range_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(side, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov_vrev,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="v_reversal_breakout", side=side,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if stream.is_entry_spread_blocked(bc, risk):
            continue
        vol = _estimate_position_volume(symbol, side, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, side, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"v_bo_{lookback}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[side] = sim["exit_utc"]
    return trades


def backtest_swing_sweep_div_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
    div_lookback_bars: int = 60,
    rsi_period: int = 14,
    min_rsi_diff: float = 2.0,
    rsi_extreme_low: float = 38.0,
    rsi_extreme_high: float = 62.0,
    min_rsi_mid_cool: float = 6.0,
    allow_double_sweep: bool = False,
    min_pen: float = 0.05,
    max_pen: float = 0.90,
    min_wick: float = 1.20,
    buf_mult: float = 0.75,
    primary_rr: float = PRIMARY_RR,
    counter_htf_min_macro_stretch_atr: float | None = None,
    min_opposing_htf_ob_room_r: float | None = None,
    same_side_sl_cooldown_hours: float = 0.0,
    london_ny_only: bool = False,
    asia_weekend_only: bool = False,
    trigger_invalidation: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    live_cent_mode: bool = False,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    sw = max(1, int(swing_left))
    div_lb = max(15, int(div_lookback_bars))
    rsi_p = max(5, int(rsi_period))
    min_bars = max(div_lb + 5, rsi_p + 10, 2 * sw + 10)
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < min_bars or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    eff_sl_tp_ov_div = _ensure_dol_htf_overrides(frames, sl_tp_overrides)

    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)

    o_a = t_df["open"].to_numpy(dtype=np.float64)
    h_a = t_df["high"].to_numpy(dtype=np.float64)
    l_a = t_df["low"].to_numpy(dtype=np.float64)
    c_a = t_df["close"].to_numpy(dtype=np.float64)
    a_a = atr(t_df, 14).to_numpy(dtype=np.float64)
    r_a = wilder_rsi(t_df["close"].astype(float), period=rsi_p).to_numpy(dtype=np.float64)
    m_e21_div = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_div = atr(m_df, 14).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )

    n = len(t_df)
    w = 2 * sw + 1
    sw_lo = np.zeros(n, dtype=bool)
    sw_hi = np.zeros(n, dtype=bool)
    sw_lo[sw : n - sw] = l_a[sw : n - sw] <= np.lib.stride_tricks.sliding_window_view(l_a, w).min(axis=1)
    sw_hi[sw : n - sw] = h_a[sw : n - sw] >= np.lib.stride_tricks.sliding_window_view(h_a, w).max(axis=1)

    i0 = max(div_lb + 5, int(t_cls.searchsorted(start_utc)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    cached_s: tuple[int, pd.DataFrame] = (-1, pd.DataFrame())
    cached_m: tuple[int, pd.DataFrame] = (-1, pd.DataFrame())

    for i in range(i0, n):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        ak = float(a_a[i])
        if not math.isfinite(ak) or ak <= 0:
            continue

        o, h, l, c = float(o_a[i]), float(h_a[i]), float(l_a[i]), float(c_a[i])
        rng, body = max(h - l, 1e-9), max(abs(c - o), 1e-9)
        bw, sw_w = min(o, c) - l, h - max(o, c)
        p_end = i - (sw + 1)
        p_start = max(rsi_p + 1, i - div_lb)
        if p_end <= p_start:
            continue

        sweep_cands: list[tuple[str, int, float]] = []
        if bw > 0 and (bw / body >= min_wick or bw / rng >= 0.35):
            for p1 in (np.nonzero(sw_lo[p_start:p_end])[0] + p_start)[::-1][:3]:
                pl = float(l_a[p1])
                mid_l = l_a[p1 + 1 : i]
                if allow_double_sweep:
                    mid_c = c_a[p1 + 1 : i]
                    eff_pl = min(pl, float(mid_l.min())) if len(mid_l) > 0 else pl
                    intact_ok = len(mid_c) == 0 or float(mid_c.min()) >= pl
                else:
                    eff_pl = pl
                    intact_ok = len(mid_l) == 0 or float(mid_l.min()) >= pl
                if intact_ok and l < eff_pl - min_pen * ak and c > pl and (pl - l) <= max_pen * ak:
                    sweep_cands.append(("buy", int(p1), pl))
                    break
        if sw_w > 0 and (sw_w / body >= min_wick or sw_w / rng >= 0.35):
            for p1 in (np.nonzero(sw_hi[p_start:p_end])[0] + p_start)[::-1][:3]:
                ph = float(h_a[p1])
                mid_h = h_a[p1 + 1 : i]
                if allow_double_sweep:
                    mid_c = c_a[p1 + 1 : i]
                    eff_ph = max(ph, float(mid_h.max())) if len(mid_h) > 0 else ph
                    intact_ok = len(mid_c) == 0 or float(mid_c.max()) <= ph
                else:
                    eff_ph = ph
                    intact_ok = len(mid_h) == 0 or float(mid_h.max()) <= ph
                if intact_ok and h > eff_ph + min_pen * ak and c < ph and (h - ph) <= max_pen * ak:
                    sweep_cands.append(("sell", int(p1), ph))
                    break
        if not sweep_cands:
            continue

        rsi_cur = float(r_a[i])
        div_passed: list[tuple[float, str, int, float, float]] = []
        for c_sd, c_p1, c_px in sweep_cands:
            c_rp1 = float(r_a[c_p1])
            c_div_ok = (
                (rsi_cur > c_rp1 + min_rsi_diff) and (c_rp1 <= rsi_extreme_low)
                if c_sd == "buy"
                else (rsi_cur < c_rp1 - min_rsi_diff) and (c_rp1 >= rsi_extreme_high)
            )
            if not c_div_ok:
                continue
            if min_rsi_mid_cool > 0.0:
                mid_s = r_a[c_p1 + 1 : i]
                if len(mid_s) == 0:
                    continue
                mc_val = (float(np.nanmax(mid_s)) - c_rp1) if c_sd == "buy" else (c_rp1 - float(np.nanmin(mid_s)))
                if not math.isfinite(mc_val) or mc_val < min_rsi_mid_cool:
                    continue
            div_passed.append((abs(rsi_cur - c_rp1), c_sd, c_p1, c_px, c_rp1))
        if not div_passed:
            continue
        div_passed.sort(key=lambda x: x[0], reverse=True)
        _, cand_side, swept_p1, swept_px, rsi_p1 = div_passed[0]

        idx_s = bisect.bisect_right(s_cls, bc)
        idx_m = bisect.bisect_right(m_cls, bc)
        if idx_s < 12 or idx_m < 12:
            continue
        if cached_s[0] != idx_s:
            cached_s = (idx_s, s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True))
        if cached_m[0] != idx_m:
            cached_m = (idx_m, m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True))
        s_sub = cached_s[1]
        m_sub = cached_m[1]

        if counter_htf_min_macro_stretch_atr is not None:
            eff_macro_left = int(macro_swing_left or sw)
            m_bias = determine_structure_bias(m_sub, left=eff_macro_left)
            s_bias = determine_structure_bias(s_sub.tail(80).reset_index(drop=True), left=sw)
            if m_bias in ("buy", "sell") and s_bias == m_bias and cand_side != m_bias:
                if idx_m < 21:
                    continue
                m_e21 = float(m_e21_div[idx_m - 1])
                m_atr = float(m_atr_div[idx_m - 1])
                if not math.isfinite(m_atr) or m_atr <= 0 or not math.isfinite(m_e21):
                    continue
                stretch_atr = ((c - m_e21) / m_atr) if cand_side == "sell" else ((m_e21 - c) / m_atr)
                if stretch_atr < float(counter_htf_min_macro_stretch_atr):
                    continue

        if same_side_sl_cooldown_hours > 0 and cand_side in last_sl_by_side:
            if (bc - last_sl_by_side[cand_side]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue

        z = SMCZone(
            lower=l if cand_side == "buy" else swept_px,
            upper=swept_px if cand_side == "buy" else h,
            side=cand_side,
            kind="sfp_sweep",
            formed_at=bc,
        )
        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        entry, fill_msc, _ = stream.resolve_entry(cand_side, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, cand_side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=sw, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **eff_sl_tp_ov_div,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            cand_side,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="swing_sweep_div", side=cand_side,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=sw,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if stream.is_entry_spread_blocked(bc, risk):
            continue
        vol = _estimate_position_volume(symbol, cand_side, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, cand_side, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, cand_side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=cand_side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"sw_div({rsi_p1:.0f}->{rsi_cur:.0f})", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[cand_side] = sim["exit_utc"]
    return trades


def _scan_broken_liq_pools_fast(
    symbol: str,
    t_df: pd.DataFrame,
    s_df: pd.DataFrame,
    m_df: pd.DataFrame,
    t_cls: pd.Series,
    s_cls: list[pd.Timestamp],
    m_cls: list[pd.Timestamp],
    t_atr_arr: np.ndarray,
    i0: int,
    *,
    swing_left: int,
    macro_swing_left: int | None = None,
    eqh_tol: float,
    exclude_htf_swing: bool,
    min_disp_prefilter: float,
) -> dict[int, dict[str, Any]]:
    eff_macro_left = int(macro_swing_left or swing_left)
    t_open_utc = pd.to_datetime(t_df["datetime"], utc=True)
    o_a = t_df["open"].to_numpy(dtype=np.float64)
    h_a = t_df["high"].to_numpy(dtype=np.float64)
    l_a = t_df["low"].to_numpy(dtype=np.float64)
    c_a = t_df["close"].to_numpy(dtype=np.float64)
    day_arr = (t_open_utc.dt.as_unit("ns").astype("int64") // 86_400_000_000_000).to_numpy(dtype=np.int64)
    hour_arr = t_open_utc.dt.hour.to_numpy(dtype=np.int8)

    n_bars = len(t_df)
    sw_low_mask = np.zeros(n_bars, dtype=bool)
    sw_high_mask = np.zeros(n_bars, dtype=bool)
    w_len = 2 * swing_left + 1
    if n_bars >= w_len:
        sw_low_mask[swing_left : n_bars - swing_left] = (
            l_a[swing_left : n_bars - swing_left] <= np.lib.stride_tricks.sliding_window_view(l_a, w_len).min(axis=1)
        )
        sw_high_mask[swing_left : n_bars - swing_left] = (
            h_a[swing_left : n_bars - swing_left] >= np.lib.stride_tricks.sliding_window_view(h_a, w_len).max(axis=1)
        )

    cached_m: tuple[int, Any, list[float], list[float]] = (-1, None, [], [])
    cached_s: tuple[tuple[int, int], Any, list[Any], list[float], list[float]] = ((-1, -1), None, [], [], [])
    cached_htf_key: tuple[tuple[int, int], int] = ((-1, -1), -1)
    htf_buy_arr = np.empty(0, dtype=np.float64)
    htf_sell_arr = np.empty(0, dtype=np.float64)

    bar_info: dict[int, dict[str, Any]] = {}
    for i in range(max(25, i0), n_bars):
        bc = t_cls.iloc[i]
        a = float(t_atr_arr[i])
        if not math.isfinite(a) or a <= 0:
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            m_sub_c = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            mb_c = determine_structure_bias(m_sub_c, left=eff_macro_left)
            m_sw = confirmed_swings(m_sub_c, left=swing_left, right=swing_left)
            m_iso = pd.to_datetime(m_sub_c["datetime"], utc=True).dt.isocalendar()
            m_yw = m_iso["year"].to_numpy(int) * 100 + m_iso["week"].to_numpy(int)
            m_buys = [s.price for s in m_sw if s.kind == "low"] + m_sub_c.groupby(m_yw)["low"].min().tolist()
            m_sells = [s.price for s in m_sw if s.kind == "high"] + m_sub_c.groupby(m_yw)["high"].max().tolist()
            cached_m = (idx_m, mb_c, m_buys, m_sells)
        s_cache_k = (idx_s, _pit_external_pool_cache_bucket(symbol, bc))
        if cached_s[0] != s_cache_k:
            s_sub_c = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            sb_c = determine_structure_bias(s_sub_c.tail(80).reset_index(drop=True), left=swing_left)
            ext_now = _get_pit_external_pools(symbol, bc, s_sub_c)
            s_sw = confirmed_swings(s_sub_c, left=swing_left, right=swing_left)
            s_iso = pd.to_datetime(s_sub_c["datetime"], utc=True).dt.isocalendar()
            s_yw = s_iso["year"].to_numpy(int) * 100 + s_iso["week"].to_numpy(int)
            s_buys = [s.price for s in s_sw if s.kind == "low"] + [p.price for p in ext_now if p.side == "buy"] + s_sub_c.groupby(s_yw)["low"].min().tolist()
            s_sells = [s.price for s in s_sw if s.kind == "high"] + [p.price for p in ext_now if p.side == "sell"] + s_sub_c.groupby(s_yw)["high"].max().tolist()
            cached_s = (s_cache_k, sb_c, ext_now, s_buys, s_sells)
        if cached_htf_key != (s_cache_k, idx_m):
            htf_buy_arr = np.sort(np.unique(np.asarray(cached_m[2] + cached_s[3], dtype=np.float64)))
            htf_sell_arr = np.sort(np.unique(np.asarray(cached_m[3] + cached_s[4], dtype=np.float64)))
            cached_htf_key = (s_cache_k, idx_m)

        o, h, l, c = float(o_a[i]), float(h_a[i]), float(l_a[i]), float(c_a[i])
        prev_c = float(c_a[i - 1])
        body = abs(c - o)
        rng = max(h - l, 1e-9)

        broken: list[tuple[float, str, float, str, str]] = []
        if body >= min_disp_prefilter * a and ((c > o and c > prev_c) or (c < o and c < prev_c)):
            is_up = c > o
            lo_p = prev_c if is_up else c
            hi_p = c if is_up else prev_c
            cand_arr = htf_sell_arr if is_up else htf_buy_arr
            j_c = int(np.searchsorted(cand_arr, lo_p, side="left"))
            hit_cand = j_c < len(cand_arr) and cand_arr[j_c] <= hi_p
            if not hit_cand:
                i_st = max(0, i - 140)
                i_sw_e = max(i_st, i - swing_left + 1)
                sw_px = h_a[i_st:i_sw_e][sw_high_mask[i_st:i_sw_e]] if is_up else l_a[i_st:i_sw_e][sw_low_mask[i_st:i_sw_e]]
                if len(sw_px) >= 2:
                    tol_m = (eqh_tol + 0.05) * a
                    in_rng = sw_px[(sw_px >= lo_p - tol_m) & (sw_px <= hi_p + tol_m)]
                    if len(in_rng) > 0 and any(int(np.sum(np.abs(sw_px - px) <= tol_m)) >= 2 for px in in_rng):
                        hit_cand = True
            if not hit_cand:
                i_st = max(0, i - 140)
                p_days = day_arr[i_st:i]
                p_hrs = hour_arr[i_st:i]
                cur_d, cur_h = day_arr[i], hour_arr[i]
                sess_lvls: list[float] = []
                u_days, u_cnts = np.unique(p_days, return_counts=True)
                valid_prev = u_days[(u_days < cur_d) & (u_cnts >= 8)]
                if len(valid_prev) > 0:
                    pd_m = p_days == valid_prev[-1]
                    sess_lvls.append(float(h_a[i_st:i][pd_m].max() if is_up else l_a[i_st:i][pd_m].min()))
                    ny_m = pd_m & (p_hrs >= 12) & (p_hrs < 21)
                    if int(ny_m.sum()) >= 6:
                        sess_lvls.append(float(h_a[i_st:i][ny_m].max() if is_up else l_a[i_st:i][ny_m].min()))
                td_m = p_days == cur_d
                if cur_h >= 7:
                    as_m = td_m & (p_hrs < 7)
                    if int(as_m.sum()) >= 6:
                        sess_lvls.append(float(h_a[i_st:i][as_m].max() if is_up else l_a[i_st:i][as_m].min()))
                if cur_h >= 12:
                    ln_m = td_m & (p_hrs >= 7) & (p_hrs < 12)
                    if int(ln_m.sum()) >= 6:
                        sess_lvls.append(float(h_a[i_st:i][ln_m].max() if is_up else l_a[i_st:i][ln_m].min()))
                hit_cand = any(lo_p <= px <= hi_p for px in sess_lvls)
            if hit_cand:
                t_sub = t_df.iloc[max(0, i - 140) : i + 1].reset_index(drop=True)
                s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
                m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
                ext_at_break = _get_pit_external_pools(symbol, bc, s_sub)
                pools = find_liquidity_pools(
                    t_sub, s_sub, m_sub,
                    swing_left=swing_left,
                    eqh_tolerance_atr=eqh_tol,
                    external_pools=ext_at_break,
                )
                for p in pools:
                    if p.tier != "major":
                        continue
                    if exclude_htf_swing and "HTF Swing" in (p.name or ""):
                        continue
                    if p.side == "sell" and is_up and prev_c <= p.price < c:
                        broken.append((float(p.price), "buy", float(p.score), str(p.kind), str(p.name or p.kind)))
                    elif p.side == "buy" and (not is_up) and c < p.price <= prev_c:
                        broken.append((float(p.price), "sell", float(p.score), str(p.kind), str(p.name or p.kind)))

        bar_info[i] = {
            "bc": bc, "idx_s": idx_s, "idx_m": idx_m,
            "mb": cached_m[1], "sb": cached_s[1], "atr": a,
            "o": o, "h": h, "l": l, "c": c, "prev_c": prev_c,
            "body": body, "rng": rng, "broken": broken,
        }
    return bar_info


def backtest_liq_breakout_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int,
    macro_swing_left: int | None = None,
    disp_mult: float,
    min_body_ratio: float,
    min_pen: float,
    max_chase: float,
    eqh_tol: float,
    min_pool_score: float,
    exclude_htf_swing: bool,
    buf_mult: float,
    primary_rr: float,
    align_setup: bool,
    london_ny_only: bool,
    asia_weekend_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    max_macro_e21_counter_atr: float | None = None,
    max_setup_e21_stretch_atr: float | None = None,
    failed_pool_cooldown_hours: float = 0.0,
    same_side_sl_cooldown_hours: float = 0.0,
    min_opposing_htf_ob_room_r: float | None = None,
    htf_bias_tf: str | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
    carry_sl_pool_exits: list[tuple[pd.Timestamp, str, float, str]] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 40 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    eff_sl_tp_ov_lbo = _ensure_dol_htf_overrides(frames, sl_tp_overrides)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    s_atr_arr = atr(s_df, 14).to_numpy(dtype=np.float64)
    m_e21_lbo = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_lbo = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_lbo = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )
    htf_df = pd.DataFrame()
    htf_cls: list[pd.Timestamp] = []
    htf_bias_cache: dict[int, str | None] = {}
    if htf_bias_tf:
        htf_raw = frames.get(htf_bias_tf, pd.DataFrame())
        if htf_raw is None or htf_raw.empty:
            return []
        htf_df = htf_raw.assign(datetime=pd.to_datetime(htf_raw["datetime"], utc=True)).sort_values("datetime").reset_index(drop=True)
        htf_cls = (htf_df["datetime"] + TIMEFRAMES[htf_bias_tf]).tolist()

    i_start = max(40, int(t_cls.searchsorted(start_utc)))
    bar_info = _scan_broken_liq_pools_fast(
        symbol, t_df, s_df, m_df, t_cls, s_cls, m_cls, t_atr_arr, i_start,
        swing_left=swing_left, macro_swing_left=macro_swing_left, eqh_tol=eqh_tol, exclude_htf_swing=exclude_htf_swing,
        min_disp_prefilter=disp_mult,
    )
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}
    recent_sl_pool_exits: list[tuple[pd.Timestamp, str, float, str]] = list(carry_sl_pool_exits) if carry_sl_pool_exits else []
    pool_cd_delta = pd.Timedelta(hours=float(failed_pool_cooldown_hours)) if failed_pool_cooldown_hours > 0 else None

    for i in range(i_start, len(t_df)):
        inf = bar_info.get(i)
        if not inf or not inf["broken"]:
            continue
        bc: pd.Timestamp = inf["bc"]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        mb, sb = inf["mb"], inf["sb"]
        if mb is None or (align_setup and sb != mb):
            continue
        if max_macro_e21_counter_atr is not None and inf["idx_m"] >= 21:
            m_a = float(m_atr_lbo[inf["idx_m"] - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_lbo[inf["idx_m"] - 1])
                m_e = float(m_e21_lbo[inf["idx_m"] - 1])
                cnt_v = ((m_c - m_e) / m_a) if mb == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue
        if htf_bias_tf:
            idx_h = bisect.bisect_right(htf_cls, bc)
            if idx_h < 12:
                continue
            if idx_h not in htf_bias_cache:
                htf_bias_cache[idx_h] = determine_structure_bias(
                    htf_df.iloc[max(0, idx_h - 80) : idx_h].reset_index(drop=True), left=swing_left
                )
            if htf_bias_cache[idx_h] != mb:
                continue
        a, body, rng = inf["atr"], inf["body"], inf["rng"]
        if body < disp_mult * a or (body / rng) < min_body_ratio:
            continue
        c, h, l = inf["c"], inf["h"], inf["l"]
        if max_setup_e21_stretch_atr is not None and inf["idx_s"] >= 21:
            s_a = float(s_atr_arr[inf["idx_s"] - 1])
            if math.isfinite(s_a) and s_a > 0:
                s_e = float(s_e21_arr[inf["idx_s"] - 1])
                st_v = ((c - s_e) / s_a) if mb == "buy" else ((s_e - c) / s_a)
                if st_v > float(max_setup_e21_stretch_atr):
                    continue
        sl_prox_tol = (float(max_chase) + 0.5) * a
        cands = []
        for px, b_side, sc, _, name in inf["broken"]:
            if b_side != mb or sc < min_pool_score:
                continue
            if pool_cd_delta is not None and any(
                (ex_ts <= bc < ex_ts + pool_cd_delta)
                and ex_sd == mb
                and abs(ex_ep - px) <= sl_prox_tol
                for ex_ts, ex_sd, ex_ep, _ in recent_sl_pool_exits
            ):
                continue
            pen = (c - px) / a if mb == "buy" else (px - c) / a
            if min_pen <= pen <= max_chase:
                cands.append((sc, -pen, px, name))
        if not cands:
            continue
        if same_side_sl_cooldown_hours > 0 and mb in last_sl_by_side:
            if (bc - last_sl_by_side[mb]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue
        cands.sort(reverse=True)
        _, _, lvl_px, lvl_name = cands[0]

        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, inf["idx_s"] - 120) : inf["idx_s"]].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, inf["idx_m"] - 80) : inf["idx_m"]].reset_index(drop=True)
        zl = min(l, lvl_px) if mb == "buy" else lvl_px
        zu = lvl_px if mb == "buy" else max(h, lvl_px)
        z = SMCZone(lower=zl, upper=zu, side=mb, kind="liq_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **eff_sl_tp_ov_lbo,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            mb,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        pit_walls_ext = _get_pit_external_pools(symbol, bc, s_sub)
        if liquidity_context.check_htf_wall_room_gate(
            symbol, mb, Decimal(str(round(entry, 5))), Decimal(str(round(risk, 5))),
            min_room_rr=Decimal("0.8"), htf_frame=s_sub, external_pools=pit_walls_ext,
        ):
            continue
        m_ctx = m_df.iloc[max(0, inf["idx_m"] - 320) : inf["idx_m"]].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="liq_breakout", side=mb,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if stream.is_entry_spread_blocked(bc, risk):
            continue
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"liq_bo:{lvl_name}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[mb] = sim["exit_utc"]
            if pool_cd_delta is not None:
                recent_sl_pool_exits.append((sim["exit_utc"], mb, entry, lvl_name))
    return trades


def backtest_liq_flip_retest_flow(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int,
    macro_swing_left: int | None = None,
    disp_mult: float,
    retest_win: int,
    min_pen: float,
    retest_tol: float,
    max_pen: float,
    max_chase: float,
    eqh_tol: float,
    min_pool_score: float,
    exclude_htf_swing: bool,
    buf_mult: float,
    primary_rr: float,
    align_setup: bool,
    london_ny_only: bool,
    asia_weekend_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    max_macro_e21_counter_atr: float | None = None,
    same_side_sl_cooldown_hours: float = 0.0,
    min_opposing_htf_ob_room_r: float | None = None,
    live_cent_mode: bool = True,
    sl_tp_overrides: dict[str, Any] | None = None,
    carry_busy_until: pd.Timestamp | None = None,
    carry_sl_by_side: dict[str, pd.Timestamp] | None = None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 45 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    eff_sl_tp_ov_flp = _ensure_dol_htf_overrides(frames, sl_tp_overrides)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = _series_to_epoch_msc(t_cls)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    o_arr = t_df["open"].to_numpy(dtype=np.float64)
    h_arr = t_df["high"].to_numpy(dtype=np.float64)
    l_arr = t_df["low"].to_numpy(dtype=np.float64)
    c_arr = t_df["close"].to_numpy(dtype=np.float64)
    m_e21_flp = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_flp = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_flp = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = _prep_opposing_htf_ob_frames(
        frames, min_opposing_htf_ob_room_r
    )

    retest_ttl = max(2, int(retest_win))
    i_start = max(45, int(t_cls.searchsorted(start_utc)))
    bar_info = _scan_broken_liq_pools_fast(
        symbol, t_df, s_df, m_df, t_cls, s_cls, m_cls, t_atr_arr, max(25, i_start - retest_ttl - 5),
        swing_left=swing_left, macro_swing_left=macro_swing_left, eqh_tol=eqh_tol, exclude_htf_swing=exclude_htf_swing,
        min_disp_prefilter=disp_mult,
    )
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = carry_busy_until
    last_sl_by_side: dict[str, pd.Timestamp] = dict(carry_sl_by_side) if carry_sl_by_side else {}

    def _bar_bounces_flip(k: int, b_idx: int, px: float, side_b: str) -> bool:
        ak = float(t_atr_arr[k])
        if not math.isfinite(ak) or ak <= 0:
            return False
        ok_v, hk_v, lk_v, ck_v = float(o_arr[k]), float(h_arr[k]), float(l_arr[k]), float(c_arr[k])
        if (side_b == "buy" and ck_v <= ok_v) or (side_b == "sell" and ck_v >= ok_v):
            return False
        if abs(ck_v - ok_v) < 0.25 * ak:
            return False
        mid_c = c_arr[b_idx + 1 : k + 1]
        if side_b == "buy":
            if float(np.min(mid_c)) < px - max_pen * ak:
                return False
            dip_lo = min(lk_v, float(l_arr[k - 1])) if k - 1 > b_idx else lk_v
            if not (px - max_pen * ak <= dip_lo <= px + retest_tol * ak):
                return False
            return px < ck_v <= px + max_chase * ak
        if float(np.max(mid_c)) > px + max_pen * ak:
            return False
        spike_hi = max(hk_v, float(h_arr[k - 1])) if k - 1 > b_idx else hk_v
        if not (px - retest_tol * ak <= spike_hi <= px + max_pen * ak):
            return False
        return px - max_chase * ak <= ck_v < px

    for i in range(i_start, len(t_df)):
        inf = bar_info.get(i)
        if not inf:
            continue
        bc: pd.Timestamp = inf["bc"]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not in_session_window(
            int(bc.hour),
            london_ny_only=london_ny_only,
            asia_weekend_only=asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        )) or _in_rollover(bc):
            continue
        if live_cent_mode and _check_pit_news_blackout(symbol, bc, news_windows_msc):
            continue
        mb, sb = inf["mb"], inf["sb"]
        if mb is None or (align_setup and sb != mb):
            continue
        if max_macro_e21_counter_atr is not None and inf["idx_m"] >= 21:
            m_a = float(m_atr_flp[inf["idx_m"] - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_flp[inf["idx_m"] - 1])
                m_e = float(m_e21_flp[inf["idx_m"] - 1])
                cnt_v = ((m_c - m_e) / m_a) if mb == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue
        a, o, h, l, c = inf["atr"], inf["o"], inf["h"], inf["l"], inf["c"]
        if (mb == "buy" and c <= o) or (mb == "sell" and c >= o):
            continue
        if abs(c - o) < 0.25 * a:
            continue

        best_flip: tuple[int, float, float, str] | None = None
        b_min = max(25, i - retest_ttl)
        for b in range(i - 2, b_min - 1, -1):
            b_inf = bar_info.get(b)
            if not b_inf or not b_inf["broken"]:
                continue
            b_atr = b_inf["atr"]
            if b_inf["body"] < disp_mult * b_atr:
                continue
            cands_b = []
            for px, b_side, sc, _, name in b_inf["broken"]:
                if b_side != mb or sc < min_pool_score:
                    continue
                b_pen = (b_inf["c"] - px) / b_atr if mb == "buy" else (px - b_inf["c"]) / b_atr
                if b_pen >= min_pen:
                    cands_b.append((sc, px, name))
            cands_b.sort(reverse=True)
            for sc, px, name in cands_b:
                if any(_bar_bounces_flip(k_prev, b, px, mb) for k_prev in range(b + 2, i)):
                    continue
                if _bar_bounces_flip(i, b, px, mb):
                    best_flip = (b, px, sc, name)
                    break
            if best_flip is not None:
                break

        if best_flip is None:
            continue
        if same_side_sl_cooldown_hours > 0 and mb in last_sl_by_side:
            if (bc - last_sl_by_side[mb]).total_seconds() < float(same_side_sl_cooldown_hours) * 3600.0:
                continue
        _, lvl_px, _, lvl_name = best_flip
        t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, inf["idx_s"] - 120) : inf["idx_s"]].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, inf["idx_m"] - 80) : inf["idx_m"]].reset_index(drop=True)
        zl = min(l, lvl_px) if mb == "buy" else lvl_px
        zu = lvl_px if mb == "buy" else max(h, lvl_px)
        z = SMCZone(lower=zl, upper=zu, side=mb, kind="liq_flip_retest", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **eff_sl_tp_ov_flp,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        if need_ob_gate and _is_blocked_by_opposing_htf_ob(
            bc,
            mb,
            entry,
            risk,
            min_opposing_htf_ob_room_r,
            h1_gate_df,
            h1_gate_cls,
            h4_gate_df,
            h4_gate_cls,
        ):
            continue
        pit_walls_ext = _get_pit_external_pools(symbol, bc, s_sub)
        if liquidity_context.check_htf_wall_room_gate(
            symbol, mb, Decimal(str(round(entry, 5))), Decimal(str(round(risk, 5))),
            min_room_rr=Decimal("0.8"), htf_frame=s_sub, external_pools=pit_walls_ext,
        ):
            continue
        m_ctx = m_df.iloc[max(0, inf["idx_m"] - 320) : inf["idx_m"]].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="liq_flip_retest", side=mb,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue
        if stream.is_entry_spread_blocked(bc, risk):
            continue
        vol = _estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode, at_utc=bc)
        opp_walls = _opposing_macro_walls(symbol, mb, s_sub, at_utc=bc)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"liq_flip:{lvl_name}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[mb] = sim["exit_utc"]
    return trades


def _ensure_tf_frame(frames: dict[str, pd.DataFrame], tf: str) -> pd.DataFrame:
    cur = frames.get(tf, pd.DataFrame())
    if cur is not None and not cur.empty:
        cur_first = pd.to_datetime(cur["datetime"].iloc[0], utc=True)
        cur_last = pd.to_datetime(cur["datetime"].iloc[-1], utc=True)
    else:
        cur_first = None
        cur_last = None
    if tf not in TIMEFRAMES:
        return cur if cur is not None else pd.DataFrame()
    target_dt = TIMEFRAMES[tf]
    for base_tf in ("1min", "3min", "5min", "9min", "15min", "45min", "1h", "3h", "4h"):
        base_df = frames.get(base_tf, pd.DataFrame())
        if base_df is None or base_df.empty or base_tf not in TIMEFRAMES:
            continue
        base_dt = TIMEFRAMES[base_tf]
        if target_dt > base_dt and (int(target_dt.total_seconds()) % int(base_dt.total_seconds()) == 0):
            base_first = pd.to_datetime(base_df["datetime"].iloc[0], utc=True)
            base_last = pd.to_datetime(base_df["datetime"].iloc[-1], utc=True)
            need_early = cur_first is None or (base_first + target_dt * 2 < cur_first)
            need_late = cur_last is None or (base_last > cur_last + target_dt)
            if not need_early and not need_late:
                continue
            b = base_df.assign(datetime=pd.to_datetime(base_df["datetime"], utc=True)).sort_values("datetime").set_index("datetime")
            agg: dict[str, str] = {"open": "first", "high": "max", "low": "min", "close": "last"}
            if "volume" in b.columns:
                agg["volume"] = "sum"
            res = b.resample(tf).agg(agg).dropna(subset=["close"]).reset_index()
            if not res.empty:
                min_complete = base_first.ceil(tf)
                max_complete_close = base_last + base_dt
                res = res[
                    (res["datetime"] >= min_complete)
                    & (res["datetime"] + target_dt <= max_complete_close)
                ].reset_index(drop=True)
            if res.empty:
                continue
            if cur is not None and not cur.empty:
                cur_utc = cur.assign(datetime=pd.to_datetime(cur["datetime"], utc=True))
                merged = pd.concat([res, cur_utc], ignore_index=True)
                res = merged.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
            frames[tf] = res
            cur = res
            cur_first = pd.to_datetime(cur["datetime"].iloc[0], utc=True)
            cur_last = pd.to_datetime(cur["datetime"].iloc[-1], utc=True)
    return cur if cur is not None else pd.DataFrame()


def _merge_ohlcv_from_ticks(frames: dict[str, pd.DataFrame], stream: SymbolPriceStream, tfs: set[str]) -> None:
    if len(stream.tick_msc) == 0:
        return
    tk_idx = pd.to_datetime(stream.tick_msc, unit="ms", utc=True)
    tk_ser = pd.Series(stream.tick_bid, index=tk_idx)
    for tf in sorted(tfs):
        if tf not in TIMEFRAMES:
            continue
        cur = frames.get(tf, pd.DataFrame())
        cur_last = pd.to_datetime(cur["datetime"].iloc[-1], utc=True) if (cur is not None and not cur.empty) else None
        if cur_last is not None and tk_idx[-1] <= cur_last + TIMEFRAMES[tf]:
            continue
        sub_ser = tk_ser[tk_idx >= (cur_last - TIMEFRAMES[tf] if cur_last is not None else tk_idx[0])]
        if sub_ser.empty:
            continue
        ohlc = sub_ser.resample(tf).ohlc().dropna(subset=["close"]).reset_index().rename(columns={"index": "datetime"})
        now_tk = tk_idx[-1]
        ohlc = ohlc[ohlc["datetime"] + TIMEFRAMES[tf] <= now_tk]
        if cur_last is not None:
            ohlc = ohlc[ohlc["datetime"] > cur_last]
        if ohlc.empty:
            continue
        if cur is not None and not cur.empty:
            cur_utc = cur.assign(datetime=pd.to_datetime(cur["datetime"], utc=True))
            if "volume" in cur_utc.columns and "volume" not in ohlc.columns:
                ohlc = ohlc.assign(volume=0.0)
            merged = pd.concat([cur_utc, ohlc], ignore_index=True)
            frames[tf] = merged.drop_duplicates("datetime", keep="first").sort_values("datetime", kind="mergesort").reset_index(drop=True)
        else:
            frames[tf] = ohlc.reset_index(drop=True)


def _resolve_isolated_paper_db_path(symbol: str, flow_id: str, data_dir: Path | None = None) -> Path | None:
    base_dir = data_dir if data_dir is not None else (ROOT / "data")
    return resolve_flow_db_path(symbol, flow_id, base_dir)


def _expected_live_origins(symbol: str, flow_id: str) -> set[str | None]:
    fid = flow_id.strip().upper()
    s1 = core_slot_flow_id(symbol, 1)
    s2 = core_slot_flow_id(symbol, 2)
    if fid in (s1, "L1"):
        return set(core_slot_matching_origins(symbol, 1))
    if fid in (s2, "L2"):
        return set(core_slot_matching_origins(symbol, 2))
    aliases = {
        "X6": {"auto_x6", "auto_l8"},
        "X7": {"auto_x7", "auto_l9"},
        "X8": {"auto_x8", "auto_l10"},
        "O1": {"auto_o1", "auto_u1"},
        "O2": {"auto_o2", "auto_u2"},
    }
    return set(aliases.get(fid, {f"auto_{fid.lower()}"}))


def _connect_sqlite_readonly(db_path: Path) -> sqlite3.Connection | None:
    if not db_path.exists() or not db_path.is_file():
        return None
    uri = f"file:{db_path.resolve().as_posix()}?mode=ro"
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=3.0)
        conn.row_factory = sqlite3.Row
        return conn
    except sqlite3.Error:
        return None


def _sqlite_table_names(conn: sqlite3.Connection) -> set[str]:
    return {str(r["name"]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}


def _read_sqlite_origins_map(conn: sqlite3.Connection, tables: set[str]) -> dict[str, str]:
    origins: dict[str, str] = {}
    for tbl in ("paper_position_owners", "paper_position_origins", "position_origins"):
        if tbl not in tables:
            continue
        cols = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({tbl})").fetchall()}
        if not {"position_id", "origin"}.issubset(cols):
            continue
        for row in conn.execute(f"SELECT position_id, origin FROM {tbl}").fetchall():
            pid = str(row["position_id"] or "").strip()
            orig = str(row["origin"] or "").strip()
            if pid and orig and pid not in origins:
                origins[pid] = orig
    return origins


def _read_symbol_auto_state_readonly(db_path: Path, symbol: str) -> Any | None:
    conn = _connect_sqlite_readonly(db_path)
    if conn is None:
        return None
    try:
        tables = _sqlite_table_names(conn)
        if "paper_symbol_auto_state" not in tables:
            return None
        row = conn.execute(
            "SELECT * FROM paper_symbol_auto_state WHERE UPPER(symbol) = ? LIMIT 1",
            (symbol.strip().upper(),),
        ).fetchone()
        if row is None:
            return None
        data = {k: row[k] for k in row.keys()}
        return SimpleNamespace(**data)
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def _resolve_db_carry_busy_until(
    symbol: str,
    flow_id: str,
    start_utc: pd.Timestamp,
    *,
    live_mode: bool,
    data_dir: Path | None = None,
) -> pd.Timestamp | None:
    cutoff_ms = int(start_utc.timestamp() * 1000)
    base_dir = data_dir if data_dir is not None else (ROOT / "data")
    sym_up = symbol.strip().upper()
    max_close_ms: int | None = None

    live_db = base_dir / "paper_trading.sqlite3"
    conn_live = _connect_sqlite_readonly(live_db)
    if conn_live is not None:
        try:
            tables = _sqlite_table_names(conn_live)
            origins_map = _read_sqlite_origins_map(conn_live, tables)
            expected_origins = {str(o).strip().lower() for o in _expected_live_origins(symbol, flow_id) if o}
            for pos_tbl in ("open_positions", "paper_positions"):
                if pos_tbl not in tables:
                    continue
                rows = conn_live.execute(
                    f"SELECT position_id, symbol, opened_at_msc FROM {pos_tbl} WHERE UPPER(symbol) = ? AND opened_at_msc < ?",
                    (sym_up, cutoff_ms),
                ).fetchall()
                for r in rows:
                    orig = origins_map.get(str(r["position_id"] or "").strip(), "").strip().lower()
                    if orig in expected_origins:
                        return pd.Timestamp("2099-12-31 00:00:00+00:00")
            for hist_tbl in ("closed_trades", "paper_trade_history"):
                if hist_tbl not in tables:
                    continue
                rows = conn_live.execute(
                    f"SELECT position_id, symbol, opened_at_msc, closed_at_msc FROM {hist_tbl} "
                    "WHERE UPPER(symbol) = ? AND opened_at_msc < ? AND closed_at_msc > ?",
                    (sym_up, cutoff_ms, cutoff_ms),
                ).fetchall()
                for r in rows:
                    orig = origins_map.get(str(r["position_id"] or "").strip(), "").strip().lower()
                    if orig in expected_origins:
                        cl_ms = int(r["closed_at_msc"])
                        max_close_ms = cl_ms if max_close_ms is None else max(max_close_ms, cl_ms)
        finally:
            conn_live.close()

    iso_path = _resolve_isolated_paper_db_path(symbol, flow_id, data_dir=base_dir)
    if iso_path and iso_path.exists() and (not live_db.exists() or iso_path.resolve() != live_db.resolve()):
        conn_iso = _connect_sqlite_readonly(iso_path)
        if conn_iso is not None:
            try:
                tables_iso = _sqlite_table_names(conn_iso)
                origins_iso = _read_sqlite_origins_map(conn_iso, tables_iso)
                for pos_tbl in ("open_positions", "paper_positions"):
                    if pos_tbl not in tables_iso:
                        continue
                    rows = conn_iso.execute(
                        f"SELECT position_id, symbol, opened_at_msc FROM {pos_tbl} WHERE UPPER(symbol) = ? AND opened_at_msc < ?",
                        (sym_up, cutoff_ms),
                    ).fetchall()
                    for r in rows:
                        orig_iso = origins_iso.get(str(r["position_id"] or "").strip(), "").strip().lower()
                        if orig_iso != "manual":
                            return pd.Timestamp("2099-12-31 00:00:00+00:00")
                for hist_tbl in ("closed_trades", "paper_trade_history"):
                    if hist_tbl not in tables_iso:
                        continue
                    rows = conn_iso.execute(
                        f"SELECT position_id, symbol, opened_at_msc, closed_at_msc FROM {hist_tbl} "
                        "WHERE UPPER(symbol) = ? AND opened_at_msc < ? AND closed_at_msc > ?",
                        (sym_up, cutoff_ms, cutoff_ms),
                    ).fetchall()
                    for r in rows:
                        orig_hist = origins_iso.get(str(r["position_id"] or "").strip(), "").strip().lower()
                        if orig_hist != "manual":
                            cl_ms = int(r["closed_at_msc"])
                            max_close_ms = cl_ms if max_close_ms is None else max(max_close_ms, cl_ms)
            finally:
                conn_iso.close()

    if max_close_ms is not None:
        return pd.Timestamp(max_close_ms, unit="ms", tz="UTC")
    return None


def _resolve_db_carry_sl_cooldowns(
    symbol: str,
    flow_id: str,
    start_utc: pd.Timestamp,
    *,
    lookback_hours: float = 24.0,
    data_dir: Path | None = None,
) -> tuple[dict[str, pd.Timestamp], list[tuple[pd.Timestamp, str, float, str]]]:
    cutoff_ms = int(start_utc.timestamp() * 1000)
    since_ms = max(0, cutoff_ms - int(max(1.0, float(lookback_hours)) * 3_600_000))
    base_dir = data_dir if data_dir is not None else (ROOT / "data")
    sym_up = symbol.strip().upper()
    last_sl_by_side: dict[str, pd.Timestamp] = {}
    sl_pool_exits: list[tuple[pd.Timestamp, str, float, str]] = []

    live_db = base_dir / "paper_trading.sqlite3"
    iso_path = _resolve_isolated_paper_db_path(symbol, flow_id, data_dir=base_dir)
    expected_origins = {str(o).strip().lower() for o in _expected_live_origins(symbol, flow_id) if o}

    db_targets: list[tuple[Path, bool]] = []
    if live_db.exists():
        db_targets.append((live_db, True))
    if iso_path and iso_path.exists() and (not live_db.exists() or iso_path.resolve() != live_db.resolve()):
        db_targets.append((iso_path, False))

    for db_p, is_live_db in db_targets:
        conn = _connect_sqlite_readonly(db_p)
        if conn is None:
            continue
        try:
            tables = _sqlite_table_names(conn)
            origins_map = _read_sqlite_origins_map(conn, tables)
            partial_done_map: dict[str, bool] = {}
            if "paper_position_lifecycle" in tables:
                lc_cols = {str(c["name"]) for c in conn.execute("PRAGMA table_info(paper_position_lifecycle)").fetchall()}
                if "partial_tp_done" in lc_cols:
                    for r_lc in conn.execute("SELECT position_id, partial_tp_done FROM paper_position_lifecycle").fetchall():
                        if r_lc["partial_tp_done"]:
                            partial_done_map[str(r_lc["position_id"])] = True
            close_notes_map: dict[str, str] = {}
            if "paper_trade_close_notes" in tables:
                for r_cn in conn.execute("SELECT position_id, close_note FROM paper_trade_close_notes").fetchall():
                    if r_cn["close_note"]:
                        close_notes_map[str(r_cn["position_id"])] = str(r_cn["close_note"])
            acct_ccy_hint: str | None = None
            if not is_live_db and "paper_account" in tables:
                pa_cols = {str(c["name"]) for c in conn.execute("PRAGMA table_info(paper_account)").fetchall()}
                sel_pa = "SELECT balance" + (", currency" if "currency" in pa_cols else "") + " FROM paper_account WHERE id = 1"
                pa_row = conn.execute(sel_pa).fetchone()
                if pa_row is not None:
                    if "currency" in pa_cols and pa_row["currency"]:
                        acct_ccy_hint = str(pa_row["currency"]).strip().upper()
                    elif pa_row["balance"] is not None:
                        try:
                            if Decimal(str(pa_row["balance"])) >= Decimal("500"):
                                acct_ccy_hint = "USC"
                        except Exception:
                            pass

            for hist_tbl in ("closed_trades", "paper_trade_history"):
                if hist_tbl not in tables:
                    continue
                rows = conn.execute(
                    f"SELECT * FROM {hist_tbl} WHERE UPPER(symbol) = ? AND closed_at_msc >= ? AND closed_at_msc <= ? "
                    "ORDER BY closed_at_msc ASC",
                    (sym_up, since_ms, cutoff_ms),
                ).fetchall()
                for r in rows:
                    rk = set(r.keys())
                    pid = str(r["position_id"] or "").strip()
                    orig = origins_map.get(pid, "").strip().lower()
                    if orig == "manual":
                        continue
                    if is_live_db and orig not in expected_origins:
                        continue
                    r_side = str(r["side"] or "").strip().lower()
                    if r_side not in ("buy", "sell"):
                        continue
                    ent_d = Decimal(str(r["entry_price"] or "0"))
                    sl_d = Decimal(str(r["stop_loss"] or "0"))
                    ex_d = Decimal(str(r["exit_price"] or "0"))
                    vol_d = Decimal(str(r["volume"] or "0")) if "volume" in rk else Decimal("0")
                    raw_ccy = r["pnl_currency"] if "pnl_currency" in rk else None
                    pnl_usd, _, _ = normalize_closed_trade_pnl(
                        r["realized_pnl"] or "0",
                        pnl_currency=raw_ccy,
                        symbol=str(r["symbol"] or symbol),
                        entry_price=ent_d,
                        exit_price=ex_d,
                        volume=vol_d,
                        is_isolated_paper=not is_live_db,
                        account_currency_hint=acct_ccy_hint if acct_ccy_hint in CENT_ACCOUNT_CURRENCIES else None,
                    )
                    sem = classify_close_outcome(
                        str(r["reason"] or ""),
                        pnl_usd,
                        side=r_side,
                        entry_price=ent_d,
                        stop_loss=sl_d,
                        symbol=str(r["symbol"] or symbol),
                        exit_price=ex_d,
                        partial_tp_done=partial_done_map.get(pid, False),
                        close_note=close_notes_map.get(pid),
                    )
                    if sem != "stop_loss":
                        continue
                    cl_ts = pd.Timestamp(int(r["closed_at_msc"]), unit="ms", tz="UTC")
                    prev_ts = last_sl_by_side.get(r_side)
                    if prev_ts is None or cl_ts > prev_ts:
                        last_sl_by_side[r_side] = cl_ts
                    if ent_d > Decimal("0"):
                        sl_pool_exits.append((cl_ts, r_side, float(ent_d), "db_carry"))
        finally:
            conn.close()
    return last_sl_by_side, sl_pool_exits


def _load_actual_db_trades(symbol: str, flow_id: str, start_utc: pd.Timestamp, data_dir: Path | None = None) -> list[str]:
    cutoff_ms = int(start_utc.timestamp() * 1000)
    base_dir = data_dir if data_dir is not None else (ROOT / "data")
    sym_up = symbol.strip().upper()
    out: list[str] = []

    iso_path = _resolve_isolated_paper_db_path(symbol, flow_id, data_dir=base_dir)
    if iso_path and iso_path.exists():
        conn_iso = _connect_sqlite_readonly(iso_path)
        if conn_iso is not None:
            try:
                tables_iso = _sqlite_table_names(conn_iso)
                for pos_tbl in ("open_positions", "paper_positions"):
                    if pos_tbl not in tables_iso:
                        continue
                    for r in conn_iso.execute(
                        f"SELECT * FROM {pos_tbl} WHERE UPPER(symbol) = ? ORDER BY opened_at_msc ASC",
                        (sym_up,),
                    ).fetchall():
                        op_ms = int(r["opened_at_msc"])
                        ts = datetime.fromtimestamp(op_ms / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                        tag = "OPEN" if op_ms >= cutoff_ms else "OPEN-CARRY"
                        out.append(
                            f"[Paper] {tag} {str(r['side']).upper()} @ {r['entry_price']} (SL={r['stop_loss']}, TP={r['take_profit']}, {ts} VN)"
                        )
                for hist_tbl in ("closed_trades", "paper_trade_history"):
                    if hist_tbl not in tables_iso:
                        continue
                    for r in conn_iso.execute(
                        f"SELECT * FROM {hist_tbl} WHERE UPPER(symbol) = ? AND (opened_at_msc >= ? OR closed_at_msc >= ?) "
                        "ORDER BY closed_at_msc DESC",
                        (sym_up, cutoff_ms, cutoff_ms),
                    ).fetchall():
                        op_ms = int(r["opened_at_msc"])
                        cl_ms = int(r["closed_at_msc"])
                        t_in = datetime.fromtimestamp(op_ms / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                        t_out = datetime.fromtimestamp(cl_ms / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                        pnl_d = Decimal(str(r["realized_pnl"]))
                        sem = classify_close_outcome(
                            str(r["reason"]),
                            pnl_d,
                            side=str(r["side"]),
                            entry_price=Decimal(str(r["entry_price"])),
                            stop_loss=Decimal(str(r["stop_loss"])),
                            symbol=str(r["symbol"]),
                        )
                        out.append(
                            f"[Paper] {t_in}->{t_out} VN {str(r['side']).upper()} @ {r['entry_price']} -> {r['exit_price']} "
                            f"(SL={r['stop_loss']}, TP={r['take_profit']}) [{sem}: {float(pnl_d):+.2f} USC]"
                        )
            finally:
                conn_iso.close()

    live_db = base_dir / "paper_trading.sqlite3"
    conn_live = _connect_sqlite_readonly(live_db)
    if conn_live is not None:
        try:
            tables = _sqlite_table_names(conn_live)
            origins_map = _read_sqlite_origins_map(conn_live, tables)
            expected_origins = {str(o).strip().lower() for o in _expected_live_origins(symbol, flow_id) if o}
            for pos_tbl in ("open_positions", "paper_positions"):
                if pos_tbl not in tables:
                    continue
                for r in conn_live.execute(
                    f"SELECT * FROM {pos_tbl} WHERE UPPER(symbol) = ? ORDER BY opened_at_msc ASC",
                    (sym_up,),
                ).fetchall():
                    orig = origins_map.get(str(r["position_id"] or "").strip(), "").strip().lower()
                    if orig in expected_origins:
                        op_ms = int(r["opened_at_msc"])
                        ts = datetime.fromtimestamp(op_ms / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                        tag = "OPEN" if op_ms >= cutoff_ms else "OPEN-CARRY"
                        out.append(
                            f"[Live] {tag} {str(r['side']).upper()} @ {r['entry_price']} (SL={r['stop_loss']}, TP={r['take_profit']}, {ts} VN)"
                        )
            for hist_tbl in ("closed_trades", "paper_trade_history"):
                if hist_tbl not in tables:
                    continue
                for r in conn_live.execute(
                    f"SELECT * FROM {hist_tbl} WHERE UPPER(symbol) = ? AND (opened_at_msc >= ? OR closed_at_msc >= ?) "
                    "ORDER BY closed_at_msc DESC",
                    (sym_up, cutoff_ms, cutoff_ms),
                ).fetchall():
                    orig = origins_map.get(str(r["position_id"] or "").strip(), "").strip().lower()
                    if orig in expected_origins:
                        op_ms = int(r["opened_at_msc"])
                        cl_ms = int(r["closed_at_msc"])
                        t_in = datetime.fromtimestamp(op_ms / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                        t_out = datetime.fromtimestamp(cl_ms / 1000, timezone.utc).astimezone(VN_TZ).strftime("%d/%m %H:%M")
                        pnl_d = Decimal(str(r["realized_pnl"]))
                        sem = classify_close_outcome(
                            str(r["reason"]),
                            pnl_d,
                            side=str(r["side"]),
                            entry_price=Decimal(str(r["entry_price"])),
                            stop_loss=Decimal(str(r["stop_loss"])),
                            symbol=str(r["symbol"]),
                        )
                        out.append(
                            f"[Live] {t_in}->{t_out} VN {str(r['side']).upper()} @ {r['entry_price']} -> {r['exit_price']} "
                            f"(SL={r['stop_loss']}, TP={r['take_profit']}) [{sem}: {float(pnl_d):+.2f} USD]"
                        )
        finally:
            conn_live.close()
    return out


DEFAULT_MANIFEST_DIR = ROOT / "data" / "backtest_runs"


def _git_commit_short_bt(root: Path) -> str:
    try:
        head = (root / ".git" / "HEAD").read_text(encoding="utf-8").strip()
        if head.startswith("ref:"):
            ref_path = root / ".git" / head.split(":", 1)[1].strip()
            if ref_path.exists():
                return ref_path.read_text(encoding="utf-8").strip()[:8]
        return head[:8] or "unknown"
    except Exception:
        return "unknown"


def summarize_execution_source_split(trades: list[SimTrade]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for key, subset in (
        ("tick_exact", [t for t in trades if getattr(t, "tick_exact", False)]),
        ("ohlc_fallback", [t for t in trades if not getattr(t, "tick_exact", False)]),
    ):
        closed = [t for t in subset if t.outcome != "OPEN"]
        tp = sum(1 for t in subset if t.outcome == "TP")
        tr = sum(1 for t in subset if t.outcome == "TRAIL")
        be = sum(1 for t in subset if t.outcome == "BE")
        sl = sum(1 for t in subset if t.outcome == "SL")
        op = sum(1 for t in subset if t.outcome == "OPEN")
        gw = sum(float(t.r_mult) for t in closed if float(t.r_mult) > 0)
        gl = abs(sum(float(t.r_mult) for t in closed if float(t.r_mult) < 0))
        pf = round(gw / gl, 2) if gl > 1e-6 else (99.0 if gw > 0 else 0.0)
        wr = round((tp + tr) / len(closed) * 100.0, 1) if closed else None
        out[key] = {
            "n": len(subset),
            "closed_n": len(closed),
            "tp": tp,
            "trail": tr,
            "be": be,
            "sl": sl,
            "open": op,
            "wr_pct": wr,
            "pf": pf,
            "net_r": round(sum(float(t.r_mult) for t in subset), 2),
        }
    return out


def build_backtest_run_manifest(
    *,
    cli_args: str,
    start_utc: pd.Timestamp,
    config_snapshot: dict[str, Any],
    cost_model: dict[str, Any],
    data_quality_by_symbol: dict[str, Any],
    trades: list[SimTrade],
    portfolio_summary: dict[str, Any] | None = None,
    db_comparison_notes: list[dict[str, Any]] | None = None,
    now_utc: datetime | None = None,
    effective_config: dict[str, Any] | None = None,
    storage_identities: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    now = now_utc.astimezone(timezone.utc) if now_utc is not None else datetime.now(timezone.utc)
    cfg_raw = json.dumps(config_snapshot, sort_keys=True, ensure_ascii=False, default=str)
    cfg_sha = hashlib.sha256(cfg_raw.encode("utf-8")).hexdigest()
    run_id = f"run_{now:%Y%m%dT%H%M%SZ}_{cfg_sha[:8]}"
    return {
        "schema_version": 1,
        "run_id": run_id,
        "generated_at_utc": now.isoformat(),
        "generated_at_vn": now.astimezone(VN_TZ).strftime("%Y-%m-%d %H:%M:%S GMT+7"),
        "timezone": "Asia/Ho_Chi_Minh",
        "git_commit": _git_commit_short_bt(ROOT),
        "builder_version": BUILDER_VERSION,
        "scope": "continuous_history_signal_and_tick_lifecycle_parity",
        "cli_args": cli_args,
        "start_utc": start_utc.isoformat(),
        "config_sha256": cfg_sha,
        "config_snapshot": config_snapshot,
        "effective_config": effective_config or {},
        "storage_identities": storage_identities or [],        "cost_model": cost_model,
        "data_quality_by_symbol": data_quality_by_symbol,
        "execution_source_split": summarize_execution_source_split(trades),
        "portfolio_replay": portfolio_summary or {},
        "trades": [
            {
                "symbol": t.symbol,
                "flow_id": t.flow_id,
                "side": t.side,
                "entry_utc": t.entry_utc.isoformat(),
                "exit_utc": t.exit_utc.isoformat(),
                "entry": t.entry,
                "sl": t.sl,
                "final_sl": t.final_sl,
                "tp": t.tp,
                "final_tp": t.final_tp,
                "exit_px": t.exit_px,
                "risk": t.risk,
                "volume": t.volume,
                "outcome": t.outcome,
                "r_mult": round(float(t.r_mult), 4),
                "tick_exact": bool(t.tick_exact),
                "note": t.note,
                "lifecycle_note": t.lifecycle_note,
            }
            for t in trades
        ],
        "db_comparison_notes": db_comparison_notes or [],
    }


def save_backtest_run_manifest(
    manifest: dict[str, Any],
    manifest_dir: Path | None = None,
) -> Path:
    out_dir = Path(manifest_dir) if manifest_dir is not None else DEFAULT_MANIFEST_DIR
    out_dir.mkdir(parents=True, exist_ok=True)
    base_name = str(manifest.get("run_id") or f"run_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}")
    target = out_dir / f"{base_name}.json"
    suffix = 2
    while target.exists():
        target = out_dir / f"{base_name}_{suffix}.json"
        suffix += 1
    tmp = target.with_suffix(".tmp")
    tmp.write_text(json.dumps(manifest, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    tmp.replace(target)
    return target


def _default_parity_flows() -> list[str]:
    ordered: list[str] = []
    seen: set[str] = set()
    for sym in LIVE_SYMBOLS:
        prof = get_symbol_profile(sym)
        if prof is None:
            continue
        if prof.enable_luong_1:
            fid1 = core_slot_flow_id(sym, 1)
            if fid1 not in seen:
                seen.add(fid1)
                ordered.append(fid1)
        if prof.enable_luong_2:
            fid2 = core_slot_flow_id(sym, 2)
            if fid2 not in seen:
                seen.add(fid2)
                ordered.append(fid2)
    for cfg in DEFAULT_EXPERIMENTAL_FLOWS:
        fid = cfg.flow_id.strip().upper()
        if fid and fid not in seen:
            seen.add(fid)
            ordered.append(fid)
    return ordered


def main() -> int:
    default_flows = _default_parity_flows()
    parser = argparse.ArgumentParser(description=f"Backtest Continuous-History Live-Parity (Tick + Lifecycle) cho toàn bộ {len(LIVE_SYMBOLS)} mã & {len(default_flows)} luồng.")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--flows", default=",".join(default_flows))
    parser.add_argument("--since-vn", default=None, help="Mốc bắt đầu giờ VN, vd '2026-12-01 00:00'")
    parser.add_argument("--days", type=float, default=4.0, help="Số ngày lùi lại nếu không truyền --since-vn")
    parser.add_argument("--full", action="store_true", help="Chạy toàn bộ lịch sử OHLCV + Tick dài nhất sẵn có trong kho")
    parser.add_argument("--sync-mt5", action="store_true", help="Kéo nến mới nhất từ MT5 trước khi backtest")
    parser.add_argument("--compare-db", action="store_true", help="In đối chiếu với lệnh thực tế trong SQLite DB")
    parser.add_argument("--seed-carry-from-db", action="store_true", help="Nạp mốc bận vị thế OPEN-CARRY mở trước start_utc từ DB")
    parser.add_argument("--no-seed-carry", action="store_true", help="Tắt tự động nạp OPEN-CARRY khi dùng --compare-db")
    parser.add_argument("--no-save-manifest", action="store_true", help="Không lưu hồ sơ run bất biến vào data/backtest_runs/")
    parser.add_argument("--manifest-dir", default=None, help="Thư mục lưu hồ sơ run bất biến (tùy chọn)")
    args = parser.parse_args()

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    wanted_flows = {f.strip().upper() for f in args.flows.split(",") if f.strip()}
    if args.full:
        start_utc = pd.Timestamp("2026-08-15 00:00:00+00:00")
    elif args.since_vn:
        start_utc = pd.Timestamp(datetime.strptime(args.since_vn, "%Y-%m-%d %H:%M").replace(tzinfo=VN_TZ)).tz_convert("UTC")
    else:
        start_utc = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=args.days)

    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    parquet_dir = ROOT / settings.parquet_dir
    exp_configs = _load_experimental_configs()
    all_tfs: set[str] = {"1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h", "1d"}
    if args.sync_mt5:
        _sync_mt5_frames(store, symbols, all_tfs)

    mode_hdr = "FULL HISTORY" if args.full else f"Từ {start_utc.tz_convert(VN_TZ).strftime('%d/%m/%Y %H:%M')} VN"
    print(f"=== BACKTEST TRUE LIVE-PARITY (TICK + LIFECYCLE) | {mode_hdr} ===")
    grand_trades = 0
    grand_r = 0.0
    grand_tp = grand_trail = grand_be = grand_sl = grand_open = 0
    all_sim_trades: list[SimTrade] = []
    config_snapshot: dict[str, Any] = {"symbols": {}, "experimental_flows": {}}
    cost_model: dict[str, Any] = {}
    data_quality_by_symbol: dict[str, Any] = {}
    db_comparison_notes: list[dict[str, Any]] = []
    main_db_path = ROOT / "data" / "paper_trading.sqlite3"
    delegated_exp_ids = {c.flow_id.strip().upper() for c in exp_configs}
    use_carry_seed = (bool(args.compare_db) or bool(args.seed_carry_from_db)) and not bool(args.no_seed_carry) and not bool(args.full)

    mmap_dir_raw = str(os.getenv(VECTOR_MMAP_ENV_VAR) or "").strip()
    mmap_bundle: MmapBundle | None = None
    if mmap_dir_raw and not args.sync_mt5:
        try:
            mmap_bundle = MmapBundle.attach(mmap_dir_raw)
        except Exception:
            mmap_bundle = None

    for sym in symbols:
        prof = get_symbol_profile(sym)
        if prof is None:
            continue
        rp_sym = get_risk_profile(sym)
        cost_model[sym] = {
            "spread_cost_fallback": float(rp_sym.spread_cost),
            "slippage_cost_fallback": float(rp_sym.slippage_cost),
            "be_offset": float(rp_sym.be_offset),
            "commission_per_lot_usd": 0.0,
            "swap_model": "swap_free_exness_cent_unmodeled",
            "note": "Tick-exact dùng trực tiếp Bid/Ask; OHLC-fallback cộng spread_cost + slippage_cost.",
        }
        auto_st = _read_symbol_auto_state_readonly(main_db_path, sym)
        frames: dict[str, pd.DataFrame] = {}
        req_start_msc = int(start_utc.timestamp() * 1000)
        bundle_start_raw = mmap_bundle.manifest.get("start_utc_msc") if mmap_bundle is not None else None
        mmap_covers_window = bundle_start_raw is None or int(bundle_start_raw) <= req_start_msc
        stream_from_mmap = (
            mmap_bundle.get_stream_tensor(sym)
            if (mmap_bundle is not None and mmap_bundle.has_symbol(sym) and mmap_covers_window)
            else None
        )
        if mmap_bundle is not None and mmap_bundle.has_symbol(sym):
            frames = mmap_bundle.get_symbol_frames(sym, sorted(all_tfs))
        else:
            frames = load_merged_symbol_frames(
                sym,
                sorted(all_tfs),
                main_ohlcv_dir=ROOT / settings.ohlcv_dir,
                tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
            )
        if stream_from_mmap is not None:
            stream = SymbolPriceStream.from_tensor(stream_from_mmap)
        else:
            stream = SymbolPriceStream(sym, frames, start_utc, parquet_dir)
        _merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"})
        news_wins = _merge_archived_news_windows(sym, _precompute_news_windows_msc(sym))
        dq = stream.data_quality_summary(start_utc, is_24_7=bool(getattr(prof, "is_24_7", False)))
        data_quality_by_symbol[sym] = dq
        tk_tag = f"ticks={len(stream.tick_msc):,}" if len(stream.tick_msc) else "sub-bars"
        gap_tag = (
            f"max_gap={dq['max_intraday_tick_gap_sec']}s, gaps>120s={dq['stale_gaps_gt_120s_count']}"
            if dq["has_tick_data"]
            else "NO_TICKS"
        )
        print(f"\n--- {sym} ({tk_tag} | {gap_tag}) ---", flush=True)

        def _report_flow(
            fid: str,
            desc: str,
            trs: list[SimTrade],
            carry_until: pd.Timestamp | None = None,
            _sym: str = sym,
        ) -> None:
            nonlocal grand_trades, grand_r, grand_tp, grand_trail, grand_be, grand_sl, grand_open
            net_r = sum(x.r_mult for x in trs)
            all_sim_trades.extend(trs)
            grand_trades += len(trs)
            grand_r += net_r
            w = sum(1 for x in trs if x.outcome == "TP")
            tr_cnt = sum(1 for x in trs if x.outcome == "TRAIL")
            be = sum(1 for x in trs if x.outcome == "BE")
            l = sum(1 for x in trs if x.outcome == "SL")
            op = sum(1 for x in trs if x.outcome == "OPEN")
            grand_tp += w
            grand_trail += tr_cnt
            grand_be += be
            grand_sl += l
            grand_open += op

            closed_trs = [x for x in trs if x.outcome != "OPEN"]
            n_cl = len(closed_trs)
            tp_pct = (w / n_cl * 100.0) if n_cl else 0.0
            pos_pct = ((w + tr_cnt) / n_cl * 100.0) if n_cl else 0.0
            gross_win = sum(x.r_mult for x in closed_trs if x.r_mult > 0)
            gross_loss = abs(sum(x.r_mult for x in closed_trs if x.r_mult < 0))
            pf_str = f"{gross_win / gross_loss:.2f}" if gross_loss > 1e-6 else ("inf" if gross_win > 0 else "0.00")
            eq_c = pk_c = mdd = 0.0
            for x in closed_trs:
                eq_c += x.r_mult
                pk_c = max(pk_c, eq_c)
                mdd = max(mdd, pk_c - eq_c)
            avg_sl = float(np.mean([x.risk for x in trs])) if trs else 0.0
            avg_tp = float(np.mean([abs(x.tp - x.entry) for x in trs])) if trs else 0.0
            span_txt = f"{trs[0].entry_utc.strftime('%d/%m')}->{trs[-1].entry_utc.strftime('%d/%m')}" if trs else "-"
            print(
                f"  [{fid:3s}] {desc:36s} | n={len(trs):2d} ({w}TP/{tr_cnt}TR/{be}BE/{l}SL/{op}OP) | "
                f"TP%={tp_pct:4.1f}% Win%={pos_pct:4.1f}% PF={pf_str:>4s} DD={mdd:4.2f}R | "
                f"AvgSL={avg_sl:g} AvgTP={avg_tp:g} [{span_txt}] | Net={net_r:+.2f}R",
                flush=True,
            )
            shown_trs = trs[-6:] if (args.full and len(trs) > 8) else trs
            if args.full and len(trs) > len(shown_trs):
                print(f"      ... (ẩn {len(trs) - len(shown_trs)} lệnh trước đó, hiển thị {len(shown_trs)} lệnh gần nhất)", flush=True)
            for x in shown_trs:
                en_vn = x.entry_utc.tz_convert(VN_TZ).strftime("%d/%m %H:%M")
                ex_vn = x.exit_utc.tz_convert(VN_TZ).strftime("%d/%m %H:%M")
                tp_chg = f"->{x.final_tp:g}" if abs(x.final_tp - x.tp) > 1e-6 else ""
                sl_chg = f"->{x.final_sl:g}" if abs(x.final_sl - x.sl) > 1e-6 else ""
                src_lbl = "TICK" if x.tick_exact else "OHLC"
                print(
                    f"      BT[{src_lbl}]: {en_vn}->{ex_vn} VN {x.side.upper():4s} {x.volume:.2f}lot @ {x.entry:g} -> {x.exit_px:g} "
                    f"(SL={x.sl:g}{sl_chg}, TP={x.tp:g}{tp_chg}) => {x.outcome} ({x.r_mult:+.2f}R) [{x.note} | {x.lifecycle_note}]",
                    flush=True,
                )
            if carry_until is not None:
                if carry_until.year >= 2099:
                    carry_txt = "Đang giữ vị thế OPEN-CARRY mở từ phiên trước suốt cửa sổ kiểm toán"
                else:
                    carry_vn = carry_until.tz_convert(VN_TZ).strftime("%d/%m %H:%M")
                    carry_txt = f"Bận vị thế nối ca (OPEN-CARRY) tới {carry_vn} VN"
                print(f"      Carry   : {carry_txt}", flush=True)
            if args.compare_db:
                db_rows = _load_actual_db_trades(_sym, fid, start_utc)
                for row in db_rows:
                    print(f"      DB      : {row}", flush=True)
                if db_rows or carry_until is not None:
                    db_comparison_notes.append({
                        "symbol": _sym,
                        "flow_id": fid,
                        "db_rows": db_rows,
                        "carry_busy_until_utc": carry_until.isoformat() if carry_until is not None else None,
                        "caveat": "Backtest liên tục từ start_utc; khi bật --compare-db hệ thống tự nạp mốc bận OPEN-CARRY từ DB của luồng.",
                    })

        slot1_id = core_slot_flow_id(sym, 1)
        slot2_id = core_slot_flow_id(sym, 2)
        slot1_delegated = slot1_id.upper() in delegated_exp_ids
        slot2_delegated = slot2_id.upper() in delegated_exp_ids
        eff_wanted_flows = set(wanted_flows)
        if "L1" in wanted_flows and slot1_delegated:
            eff_wanted_flows.add(slot1_id.upper())
        if "L2" in wanted_flows and slot2_delegated:
            eff_wanted_flows.add(slot2_id.upper())
        want_slot1 = (not slot1_delegated) and ((slot1_id in wanted_flows) or ("L1" in wanted_flows))
        want_slot2 = (not slot2_delegated) and ((slot2_id in wanted_flows) or ("L2" in wanted_flows))

        if want_slot1 and prof.enable_luong_1:
            l1_ob_only = (
                bool(auto_st.l1_ob_only)
                if (auto_st is not None and getattr(auto_st, "l1_ob_only", None) is not None)
                else bool(prof.l1_ob_only)
            )
            l1_comp = bool(getattr(prof, "l1_composite_poi", False))
            l1_align = (
                bool(auto_st.l1_align_setup)
                if (auto_st is not None and getattr(auto_st, "l1_align_setup", None) is not None)
                else bool(getattr(prof, "l1_align_setup", False))
            )
            l1_lon_ny = (
                bool(auto_st.l1_london_ny_only)
                if (auto_st is not None and getattr(auto_st, "l1_london_ny_only", None) is not None)
                else bool(getattr(prof, "l1_london_ny_only", False))
            )
            l1_poi = "composite_poi" if l1_comp else ("ob_only" if l1_ob_only else "ob_and_fvg")
            l1_trig = (auto_st.trigger_tf if (auto_st and auto_st.trigger_tf) else None) or prof.trigger_tf
            l1_setup = (auto_st.setup_tf if (auto_st and auto_st.setup_tf) else None) or prof.setup_tf
            l1_macro = (auto_st.macro_tf if (auto_st and auto_st.macro_tf) else None) or prof.macro_tf
            l1_disp = float(auto_st.displacement_mult) if auto_st else prof.default_displacement_mult
            l1_buf = float(auto_st.buffer_atr_mult) if auto_st else prof.default_buffer_atr_mult
            l1_sw = int(auto_st.swing_left) if auto_st else prof.default_swing_left
            l1_rr = (
                float(auto_st.primary_rr)
                if (auto_st is not None and getattr(auto_st, "primary_rr", None) is not None)
                else float(getattr(prof, "default_primary_rr", PRIMARY_RR) or PRIMARY_RR)
            )
            l1_max_chase = (
                float(auto_st.max_chase_atr)
                if (auto_st is not None and getattr(auto_st, "max_chase_atr", None) is not None)
                else float(getattr(prof, "l1_default_max_chase_atr", None) or L1_MAX_CHASE_ATR)
            )
            l1_max_mss_body = (
                float(auto_st.max_mss_body_atr)
                if (auto_st is not None and getattr(auto_st, "max_mss_body_atr", None) is not None)
                else float(L1_MAX_MSS_BODY_ATR)
            )
            for _tf in (l1_trig, l1_setup, l1_macro, "15min"):
                _ensure_tf_frame(frames, _tf)

            def _pick_ov(db_attr: str, prof_attr: str, _st: Any = auto_st, _pr: Any = prof) -> Any:
                v_db = getattr(_st, db_attr, None) if _st is not None else None
                return v_db if v_db is not None else getattr(_pr, prof_attr, None)

            l1_sl_tp_ov = {
                "buffer_cap_atr": getattr(prof, "l1_buffer_cap_atr", None),
                "sl_min_dist": _pick_ov("l1_sl_min_dist", "l1_sl_min_dist"),
                "sl_max_dist": _pick_ov("l1_sl_max_dist", "l1_sl_max_dist"),
                "max_sl_atr": _pick_ov("l1_max_sl_atr", "l1_max_sl_atr"),
                "max_sl_chase_atr": _pick_ov("l1_max_sl_chase_atr", "l1_max_sl_chase_atr"),
                "tp_floor_override": _pick_ov("l1_tp_floor", "l1_tp_floor"),
                "tp_ceiling_override": _pick_ov("l1_tp_ceiling", "l1_tp_ceiling"),
            }
            l1_is_live = (
                bool(auto_st.l1_live_mode)
                if (auto_st is not None and getattr(auto_st, "l1_live_mode", None) is not None)
                else bool(getattr(prof, "l1_live_mode", False))
            )
            l1_trig_inv = bool(getattr(prof, "l1_trigger_invalidation", False))
            config_snapshot["symbols"].setdefault(sym, {})[slot1_id] = {
                "trigger_tf": l1_trig, "setup_tf": l1_setup, "macro_tf": l1_macro,
                "displacement_mult": l1_disp, "buffer_atr_mult": l1_buf,
                "swing_left": l1_sw, "primary_rr": l1_rr,
                "max_chase_atr": l1_max_chase, "max_mss_body_atr": l1_max_mss_body,
                "ob_only": l1_ob_only, "composite_poi": l1_comp, "align_setup": l1_align, "london_ny_only": l1_lon_ny,
                "trigger_invalidation": l1_trig_inv,
                "sl_tp_overrides": l1_sl_tp_ov, "live_cent_mode": l1_is_live,
            }
            l1_cnt_e21 = _pick_ov("l1_max_macro_e21_counter_atr", "l1_max_macro_e21_counter_atr")
            carry_s1 = _resolve_db_carry_busy_until(sym, slot1_id, start_utc, live_mode=l1_is_live) if use_carry_seed else None
            t1 = backtest_l1_v2_flow(
                sym, l1_trig, l1_setup, l1_macro, frames, stream, news_wins, start_utc,
                ob_only=l1_ob_only, composite_poi=l1_comp, swing_left=l1_sw, disp_mult=l1_disp,
                buf_mult=l1_buf, primary_rr=l1_rr, align_setup=l1_align,
                london_ny_only=l1_lon_ny, trigger_invalidation=l1_trig_inv, max_chase=l1_max_chase, max_mss_body=l1_max_mss_body,
                max_macro_e21_counter_atr=l1_cnt_e21,
                live_cent_mode=l1_is_live, sl_tp_overrides=l1_sl_tp_ov,
                carry_busy_until=carry_s1,
            )
            for _x in t1:
                _x.flow_id = slot1_id
            _report_flow(slot1_id, f"{l1_poi} ({l1_trig}/{l1_setup}/{l1_macro})", t1, carry_until=carry_s1)

        if want_slot2 and prof.enable_luong_2:
            l2_trig = (auto_st.l2_trigger_tf if auto_st else None) or prof.l2_trigger_tf or prof.trigger_tf
            l2_setup = (auto_st.l2_setup_tf if auto_st else None) or prof.l2_setup_tf or prof.setup_tf
            l2_macro = (auto_st.l2_macro_tf if auto_st else None) or prof.l2_macro_tf or prof.macro_tf
            l2_sw = int(auto_st.l2_swing_left) if auto_st else (prof.l2_default_swing_left or prof.default_swing_left)
            l2_min_pen = (
                float(auto_st.l2_min_penetration_atr)
                if auto_st is not None and auto_st.l2_min_penetration_atr is not None
                else float(0.025 if prof.l2_default_min_penetration_atr is None else prof.l2_default_min_penetration_atr)
            )
            l2_max_pen = float(auto_st.max_penetration_atr) if auto_st else prof.default_max_penetration_atr
            l2_wick = float(auto_st.min_wick_body_ratio) if auto_st else prof.default_min_wick_body_ratio
            l2_eqh = float(auto_st.eqh_tolerance_atr) if auto_st else prof.default_eqh_tolerance_atr
            l2_buf = float(auto_st.l2_buffer_atr_mult) if auto_st else (prof.l2_default_buffer_atr_mult or prof.default_buffer_atr_mult)
            l2_rr = float(auto_st.l2_primary_rr) if auto_st else (getattr(prof, "l2_default_primary_rr", None) or PRIMARY_RR)
            l2_min_opp = (
                float(auto_st.l2_min_opposing_rr)
                if (auto_st is not None and getattr(auto_st, "l2_min_opposing_rr", None) is not None)
                else float(getattr(prof, "l2_default_min_opposing_rr", None) or MIN_OPPOSING_RR)
            )
            l2_max_opp = (
                float(auto_st.l2_max_opposing_rr)
                if (auto_st is not None and getattr(auto_st, "l2_max_opposing_rr", None) is not None)
                else float(getattr(prof, "l2_default_max_opposing_rr", None) or MAX_OPPOSING_RR)
            )
            l2_min_sc = float(auto_st.l2_min_pool_score or 0.0) if (auto_st and auto_st.l2_min_pool_score is not None) else float(prof.l2_default_min_pool_score or 0.0)
            l2_cnt = bool(auto_st.l2_allow_counter_setup) if (auto_st and auto_st.l2_allow_counter_setup is not None) else prof.allow_l2_counter_setup
            l2_excl_htf = (
                bool(auto_st.l2_exclude_htf_swing)
                if (auto_st is not None and getattr(auto_st, "l2_exclude_htf_swing", None) is not None)
                else bool(getattr(prof, "l2_exclude_htf_swing", False))
            )
            l2_is_live = (
                bool(auto_st.l2_live_mode)
                if (auto_st is not None and getattr(auto_st, "l2_live_mode", None) is not None)
                else bool(getattr(prof, "l2_live_mode", False))
            )

            def _pick_l2_ov(db_attr: str, prof_attr: str, _st: Any = auto_st, _pr: Any = prof) -> Any:
                v_db = getattr(_st, db_attr, None) if _st is not None else None
                return v_db if v_db is not None else getattr(_pr, prof_attr, None)

            l2_sl_tp_ov = {
                "min_opp_rr": l2_min_opp,
                "max_opp_rr": l2_max_opp,
                "buffer_cap_atr": getattr(prof, "l2_buffer_cap_atr", None),
                "sl_min_dist": _pick_l2_ov("l2_sl_min_dist", "l2_sl_min_dist"),
                "sl_max_dist": _pick_l2_ov("l2_sl_max_dist", "l2_sl_max_dist"),
                "max_sl_atr": _pick_l2_ov("l2_max_sl_atr", "l2_max_sl_atr"),
                "max_sl_chase_atr": _pick_l2_ov("l2_max_sl_chase_atr", "l2_max_sl_chase_atr"),
                "tp_floor_override": _pick_l2_ov("l2_tp_floor", "l2_tp_floor"),
                "tp_ceiling_override": _pick_l2_ov("l2_tp_ceiling", "l2_tp_ceiling"),
            }
            config_snapshot["symbols"].setdefault(sym, {})[slot2_id] = {
                "trigger_tf": l2_trig, "setup_tf": l2_setup, "macro_tf": l2_macro,
                "swing_left": l2_sw, "min_pen": l2_min_pen, "max_pen": l2_max_pen,
                "min_wick": l2_wick, "eqh_tol": l2_eqh, "buffer_atr_mult": l2_buf,
                "primary_rr": l2_rr, "min_pool_score": l2_min_sc,
                "exclude_htf_swing": l2_excl_htf, "sl_tp_overrides": l2_sl_tp_ov,
                "live_cent_mode": l2_is_live,
            }
            for _tf in (l2_trig, l2_setup, l2_macro, "15min"):
                _ensure_tf_frame(frames, _tf)
            l2_lon_ny = bool(getattr(prof, "l2_london_ny_only", False))
            carry_s2 = _resolve_db_carry_busy_until(sym, slot2_id, start_utc, live_mode=l2_is_live) if use_carry_seed else None
            t2 = backtest_sfp_flow(
                sym, slot2_id, l2_trig, l2_setup, l2_macro, frames, stream, news_wins, start_utc,
                swing_left=l2_sw, min_pen=l2_min_pen, max_pen=l2_max_pen,
                min_wick=l2_wick, eqh_tol=l2_eqh, buf_mult=l2_buf, primary_rr=l2_rr,
                allow_counter_setup=l2_cnt, min_pool_score=l2_min_sc,
                exclude_htf_swing=l2_excl_htf, london_ny_only=l2_lon_ny,
                apply_antitrap_shield=l2_is_live, use_select_target=True, live_cent_mode=l2_is_live,
                sl_tp_overrides=l2_sl_tp_ov,
                carry_busy_until=carry_s2,
            )
            _report_flow(slot2_id, f"sfp_sweep ({l2_trig}/{l2_setup}/{l2_macro})", t2, carry_until=carry_s2)

        for cfg in exp_configs:
            if cfg.flow_id not in eff_wanted_flows or cfg.symbol.upper() != sym.upper() or not cfg.enabled:
                continue
            for _tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min"):
                _ensure_tf_frame(frames, _tf)
            if cfg.poi_kind in ("liq_breakout", "sfp_sweep", "key_liquidity_sfp") and cfg.htf_bias_tf:
                _ensure_tf_frame(frames, cfg.htf_bias_tf)
            if (cfg.min_opposing_htf_ob_room_r is not None and cfg.min_opposing_htf_ob_room_r > 0) or cfg.tp_mode != "legacy_rr":
                _ensure_tf_frame(frames, "1h")
                _ensure_tf_frame(frames, "4h")
            dol_htf_lookup: tuple[pd.DataFrame, pd.Series, pd.DataFrame, pd.Series] | None = None
            if cfg.tp_mode != "legacy_rr":
                h1_raw_d = frames.get("1h", pd.DataFrame())
                h4_raw_d = frames.get("4h", pd.DataFrame())
                h1_s_d = h1_raw_d.sort_values("datetime").reset_index(drop=True) if not h1_raw_d.empty else pd.DataFrame()
                h4_s_d = h4_raw_d.sort_values("datetime").reset_index(drop=True) if not h4_raw_d.empty else pd.DataFrame()
                h1_c_d = pd.to_datetime(h1_s_d["datetime"], utc=True) + TIMEFRAMES["1h"] if not h1_s_d.empty else pd.Series(dtype="datetime64[ns, UTC]")
                h4_c_d = pd.to_datetime(h4_s_d["datetime"], utc=True) + TIMEFRAMES["4h"] if not h4_s_d.empty else pd.Series(dtype="datetime64[ns, UTC]")
                dol_htf_lookup = (h1_s_d, h1_c_d, h4_s_d, h4_c_d)
            cfg_sl_tp_ov = {
                "buffer_cap_atr": cfg.buffer_cap_atr,
                "sl_min_dist": cfg.sl_min_dist,
                "sl_max_dist": cfg.sl_max_dist,
                "max_sl_atr": cfg.max_sl_atr,
                "max_sl_chase_atr": cfg.max_sl_chase_atr,
                "tp_floor_override": cfg.tp_floor,
                "tp_ceiling_override": cfg.tp_ceiling,
                "tp_mode": cfg.tp_mode,
                "poi_kind": cfg.poi_kind,
                "eqh_tolerance_atr": float(cfg.eqh_tolerance_atr),
                "dol_params": (
                    liquidity_context.TieredDOLParams(
                        min_effective_rr=float(cfg.min_effective_rr),
                        max_dol_rr_cap=float(cfg.max_dol_rr_cap),
                        outward_extra_rr=float(cfg.outward_extra_rr),
                        dol_front_run_atr=float(cfg.dol_front_run_atr),
                        wall_front_pad_atr=float(cfg.wall_front_pad_atr),
                        inward_min_score=float(cfg.inward_min_score),
                        outward_min_score=float(cfg.outward_min_score),
                        hard_wall_min_rr=float(cfg.hard_wall_min_rr),
                        block_on_4h_ob_wall=bool(cfg.block_on_4h_ob_wall),
                    )
                    if cfg.tp_mode != "legacy_rr"
                    else None
                ),
                "dol_htf_lookup": dol_htf_lookup,
            }
            carry_exp = _resolve_db_carry_busy_until(sym, cfg.flow_id, start_utc, live_mode=bool(cfg.live_mode)) if use_carry_seed else None
            carry_sl_map, carry_sl_pools = (
                _resolve_db_carry_sl_cooldowns(
                    sym,
                    cfg.flow_id,
                    start_utc,
                    lookback_hours=max(
                        24.0,
                        float(cfg.same_side_sl_cooldown_hours or 0.0) + 2.0,
                        float(cfg.failed_pool_cooldown_hours or 0.0) + 2.0,
                    ),
                )
                if use_carry_seed
                else ({}, [])
            )
            if cfg.poi_kind in ("sfp_sweep", "key_liquidity_sfp"):
                tx = backtest_sfp_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    min_pen=cfg.min_penetration_atr, max_pen=cfg.max_penetration_atr,
                    min_wick=cfg.min_wick_body_ratio, eqh_tol=cfg.eqh_tolerance_atr,
                    buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                    poi_kind=cfg.poi_kind,
                    allow_counter_setup=cfg.allow_counter_setup,
                    min_pool_score=cfg.min_pool_score,
                    exclude_htf_swing=cfg.exclude_htf_swing,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    max_macro_adx=cfg.max_macro_adx,
                    max_setup_adx=cfg.max_setup_adx,
                    htf_bias_tf=cfg.htf_bias_tf,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    apply_antitrap_shield=False, use_select_target=False, live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            elif cfg.poi_kind == "smc_poi_stack":
                tx = backtest_smc_poi_stack_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    disp_mult=cfg.displacement_mult,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    max_chase=cfg.max_chase_atr,
                    max_mss_body=cfg.max_mss_body_atr,
                    retest_win=cfg.retest_window_bars,
                    ob_only=bool(cfg.ob_only),
                    composite_poi=bool(cfg.composite_poi),
                    enable_fvg_inducement_shield=bool(cfg.enable_fvg_inducement_shield),
                    weekend_require_mss=bool(cfg.weekend_require_mss),
                    trigger_invalidation=bool(cfg.trigger_invalidation),
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            elif cfg.poi_kind == "ema_pullback":
                tx = backtest_ema_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    disp_mult=cfg.displacement_mult, max_body_mult=cfg.max_mss_body_atr,
                    buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    late_session_start_utc=cfg.late_session_start_utc,
                    late_session_max_setup_e21_stretch_atr=cfg.late_session_max_setup_e21_stretch_atr,
                    live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            elif cfg.poi_kind == "range_breakout":
                tx = backtest_breakout_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    lookback=cfg.breakout_lookback,
                    max_box_width_atr=cfg.max_box_width_atr,
                    disp_mult=cfg.displacement_mult,
                    max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    max_setup_e21_stretch_atr=cfg.max_setup_e21_stretch_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            elif cfg.poi_kind == "range_mean_reversion":
                _ensure_tf_frame(frames, "1d")
                tx = backtest_range_mean_reversion_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    max_macro_adx=float(cfg.max_macro_adx if cfg.max_macro_adx is not None else 25.0),
                    max_setup_adx=float(cfg.max_setup_adx if cfg.max_setup_adx is not None else 32.0),
                    bb_period=int(cfg.bb_period),
                    bb_std=float(cfg.bb_std),
                    min_setup_e21_stretch_atr=float(cfg.min_setup_e21_stretch_atr),
                    d1_trend_align_adx=cfg.d1_trend_align_adx,
                    rsi_period=int(cfg.rsi_period),
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    require_sweep_confirm=cfg.require_sweep_confirm,
                    sweep_lookback_bars=int(cfg.sweep_lookback_bars),
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            elif cfg.poi_kind == "v_reversal_breakout":
                tx = backtest_v_reversal_breakout_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
                    lookback=cfg.breakout_lookback, disp_mult=cfg.displacement_mult,
                    max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr, min_stretch_atr=cfg.min_stretch_atr,
                    max_macro_e21_overshoot_atr=cfg.max_macro_e21_overshoot_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            elif cfg.poi_kind == "swing_sweep_div":
                tx = backtest_swing_sweep_div_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    div_lookback_bars=cfg.div_lookback_bars,
                    rsi_period=cfg.rsi_period,
                    min_rsi_diff=cfg.min_rsi_diff,
                    rsi_extreme_low=cfg.rsi_extreme_low,
                    rsi_extreme_high=cfg.rsi_extreme_high,
                    min_rsi_mid_cool=cfg.min_rsi_mid_cool,
                    allow_double_sweep=bool(getattr(cfg, "allow_double_sweep", False)),
                    min_pen=cfg.min_penetration_atr,
                    max_pen=cfg.max_penetration_atr,
                    min_wick=cfg.min_wick_body_ratio,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    counter_htf_min_macro_stretch_atr=cfg.counter_htf_min_macro_stretch_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            elif cfg.poi_kind == "liq_breakout":
                tx = backtest_liq_breakout_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    disp_mult=cfg.displacement_mult,
                    min_body_ratio=cfg.min_body_ratio,
                    min_pen=cfg.min_penetration_atr,
                    max_chase=cfg.max_chase_atr,
                    eqh_tol=cfg.eqh_tolerance_atr,
                    min_pool_score=cfg.min_pool_score,
                    exclude_htf_swing=cfg.exclude_htf_swing,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    align_setup=cfg.align_setup_bias,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    max_setup_e21_stretch_atr=cfg.max_setup_e21_stretch_atr,
                    failed_pool_cooldown_hours=cfg.failed_pool_cooldown_hours,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    htf_bias_tf=cfg.htf_bias_tf,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                    carry_sl_pool_exits=carry_sl_pools,
                )
            elif cfg.poi_kind == "liq_flip_retest":
                tx = backtest_liq_flip_retest_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    disp_mult=cfg.displacement_mult,
                    retest_win=cfg.retest_window_bars,
                    min_pen=cfg.min_penetration_atr,
                    retest_tol=cfg.retest_tol_atr,
                    max_pen=cfg.max_penetration_atr,
                    max_chase=cfg.max_chase_atr,
                    eqh_tol=cfg.eqh_tolerance_atr,
                    min_pool_score=cfg.min_pool_score,
                    exclude_htf_swing=cfg.exclude_htf_swing,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    align_setup=cfg.align_setup_bias,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            elif cfg.poi_kind == "ict_2022":
                tx = backtest_ict_2022_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    max_chase=cfg.max_chase_atr,
                    max_mss_body=cfg.max_mss_body_atr,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            elif cfg.poi_kind == "silver_bullet":
                tx = backtest_silver_bullet_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    disp_mult=cfg.displacement_mult,
                    buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr,
                    max_chase=cfg.max_chase_atr,
                    max_mss_body=cfg.max_mss_body_atr,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            else:
                tx = backtest_experimental_poi_flow(
                    sym, cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                    frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left,
                    macro_swing_left=cfg.macro_swing_left,
                    disp_mult=cfg.displacement_mult, buf_mult=cfg.buffer_atr_mult,
                    primary_rr=cfg.primary_rr, max_chase=cfg.max_chase_atr,
                    max_mss_body=cfg.max_mss_body_atr, zone_ttl_bars=cfg.zone_ttl_bars,
                    retest_win=cfg.retest_window_bars,
                    london_ny_only=cfg.london_ny_only,
                    asia_weekend_only=cfg.asia_weekend_only,
                    trigger_invalidation=bool(cfg.trigger_invalidation),
                    session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc,
                    align_setup=cfg.align_setup_bias,
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                    live_cent_mode=bool(cfg.live_mode),
                    sl_tp_overrides=cfg_sl_tp_ov,
                    carry_busy_until=carry_exp,
                    carry_sl_by_side=carry_sl_map,
                )
            config_snapshot["experimental_flows"][cfg.flow_id] = asdict(cfg)
            _report_flow(cfg.flow_id, f"{cfg.poi_kind} ({cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf})", tx, carry_until=carry_exp)

    print(
        f"\n=== TỔNG CỘNG (cộng từng flow độc lập, KHÔNG qua cổng danh mục; xem PORTFOLIO REPLAY bên dưới để có kết quả danh mục): {grand_trades} lệnh "
        f"({grand_tp} TP | {grand_trail} TRAIL | {grand_be} BE | {grand_sl} SL | {grand_open} OPEN) | Net = {grand_r:+.2f}R ==="
    )
    replay_summary: dict[str, Any] = {}
    if all_sim_trades:
        replay_res = replay_portfolio(all_sim_trades)
        print(format_replay_report(replay_res))
        replay_summary = {
            "accepted": len(replay_res.accepted),
            "rejected": len(replay_res.rejected),
            "net_r_accepted": round(replay_res.net_r_accepted, 2),
            "final_equity": round(replay_res.final_equity, 2),
            "return_pct": round(replay_res.return_pct, 2),
            "max_drawdown_pct": round(replay_res.max_drawdown_pct, 2),
            "peak_open": replay_res.peak_open,
            "peak_open_risk_pct": round(replay_res.peak_open_risk_pct, 2),
        }
    split = summarize_execution_source_split(all_sim_trades)
    print(
        f"=== TÁCH NGUỒN GIÁ: TICK-EXACT n={split['tick_exact']['n']} (WR={split['tick_exact']['wr_pct']}%, PF={split['tick_exact']['pf']}, Net={split['tick_exact']['net_r']:+.2f}R) "
        f"| OHLC-FALLBACK n={split['ohlc_fallback']['n']} (WR={split['ohlc_fallback']['wr_pct']}%, PF={split['ohlc_fallback']['pf']}, Net={split['ohlc_fallback']['net_r']:+.2f}R) ==="
    )
    print("=== MÔ HÌNH CHI PHÍ: Exness Cent Zero-Commission ($0/lot), Swap-Free; Tick dùng trực tiếp Bid/Ask, OHLC fallback cộng spread_cost + slippage_cost ===")
    if not args.no_save_manifest:
        cli_txt = " ".join(sys.argv)
        eff_snapshot = resolve_effective_config_snapshot()
        if eff_snapshot.degraded:
            print(f"=== CẢNH BÁO CONFIG_DEGRADED: {'; '.join(eff_snapshot.degraded_reasons)} ===")
        flow_ids_seen = sorted({(t.symbol, t.flow_id) for t in all_sim_trades})
        storage_ids: list[dict[str, Any]] = []
        for sym_i, fid_i in flow_ids_seen:
            ident = resolve_flow_storage_identity(sym_i, fid_i, ROOT / "data")
            if ident is not None:
                storage_ids.append(ident.to_manifest())
        manifest = build_backtest_run_manifest(
            cli_args=cli_txt,
            start_utc=start_utc,
            config_snapshot=config_snapshot,
            cost_model=cost_model,
            data_quality_by_symbol=data_quality_by_symbol,
            trades=all_sim_trades,
            portfolio_summary=replay_summary,
            db_comparison_notes=db_comparison_notes,
            effective_config=eff_snapshot.to_manifest(),
            storage_identities=storage_ids,
        )
        m_dir = Path(args.manifest_dir) if args.manifest_dir else None
        saved_path = save_backtest_run_manifest(manifest, manifest_dir=m_dir)
        print(f"=== ĐÃ LƯU RUN MANIFEST BẤT BIẾN: {saved_path} (sha256={manifest['config_sha256'][:12]}) ===")
    if mmap_bundle is not None:
        mmap_bundle.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
