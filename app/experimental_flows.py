from __future__ import annotations

import copy
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
import math
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Sequence

import numpy as np
import pandas as pd

from .config import Settings
from .configs import (
    CENT_ACCOUNT_CURRENCIES,
    DEAD_ROLLOVER_END_HOUR_UTC,
    DEAD_ROLLOVER_END_MINUTE_UTC,
    DEAD_ROLLOVER_START_HOUR_UTC,
    EFFECTIVE_BUFFER_CAP_ATR,
    FLOW_DAILY_STOP_R,
    FLOW_PAPER_INITIAL_BALANCE,
    L1_DISCOUNT_PULLBACK_CAP,
    L1_MAX_CHASE_ATR,
    L1_MAX_MSS_BODY_ATR,
    L1_MAX_PRIOR_TOUCHES,
    L1_POI_STACK_SIZE,
    L1_REJECT_DEEP_MITIGATED,
    L1_RETEST_BREATHING_ATR,
    LONDON_NY_SESSION_END_HOUR_UTC,
    LONDON_NY_SESSION_START_HOUR_UTC,
    MAX_OPPOSING_RR,
    MAX_QUOTE_AGE_SECONDS,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    MIN_OPPOSING_RR,
    PRIMARY_RR,
    QUOTE_FRESHNESS_RETRY_SECONDS,
    THICK_ZONE_CE_THRESHOLD_ATR,
    TRADE_RISK_FRACTION,
    US_SESSION_HOURS_UTC,
    US_SESSION_MAX_SL_MULT,
    core_slot_flow_id,
    core_slot_matching_origins,
    get_risk_profile,
    normalize_closed_trade_pnl,
    resolve_dynamic_sl_tp_bounds,
    risk_profiles,
)
from .execution_mode import BLOCKED, compute_effective_mode
from .indicators import adx, atr, ema, wilder_rsi
from . import liquidity_context
from .market_data import MT5MarketDataService
from .smc_data_quality import VALID_STRATEGY_TIMEFRAMES

TIMEFRAMES: dict[str, pd.Timedelta] = {
    tf: (
        pd.Timedelta(days=7) if tf == "1w" else
        pd.Timedelta(days=30) if tf == "1M" else
        pd.Timedelta(tf)
    )
    for tf in VALID_STRATEGY_TIMEFRAMES
}
_VALID_POI_KINDS: frozenset[str] = frozenset(
    {
        "smc_poi_stack",
        "key_liquidity_sfp",
        "sfp_sweep",
        "ob_and_fvg",
        "order_block",
        "ob_only",
        "fvg",
        "fvg_only",
        "breaker_ob",
        "ifvg",
        "bpr_fvg",
        "displacement_ob",
        "displacement_fvg",
        "unicorn",
        "ict_2022",
        "silver_bullet",
        "ote_confluence",
        "ema_pullback",
        "range_breakout",
        "range_mean_reversion",
        "v_reversal_breakout",
        "swing_sweep_div",
        "liq_breakout",
        "liq_flip_retest",
    }
)
from . import tuning_journal
from .paper_api import PaperTradingService
from .paper_store import PaperStore
from .paper_trading import PaperTradingError, Quote, entry_price
from .smc_risk import classify_close_outcome
from .symbol_specs import CENT_SYMBOL_SPECS
from .smc_strategy import (
    Bias,
    MarketContextSnapshot,
    SMCZone,
    analyze_market_context,
    check_silver_bullet_killzone,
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

logger = logging.getLogger(__name__)
_WARN_MONO_BY_KEY: dict[str, float] = {}
_WARN_INTERVAL_SECONDS = 300.0


def _log_warn_throttled(key: str, msg: str, *args: Any) -> None:
    now_m = time.monotonic()
    last_m = _WARN_MONO_BY_KEY.get(key, -1e9)
    if (now_m - last_m) >= _WARN_INTERVAL_SECONDS:
        _WARN_MONO_BY_KEY[key] = now_m
        logger.warning(msg, *args)

ROOT_DIR = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)
FLOWS_SEED_CONFIG_PATH = ROOT_DIR / "configs" / "flows_seed.json"
DEFAULT_PAPER_DB_PATH = ROOT_DIR / "data" / "paper_trading.sqlite3"
_LIVE_PIT_ARCHIVE_KEY: tuple[str, float] = ("", -1.0)
_LIVE_PIT_ARCHIVE_BY_SYM: dict[str, Any] = {}
_ORIG_GET_EXT_POOLS = liquidity_context.get_external_liquidity_pools


_LIVE_PIT_ARCHIVE_LOCK = threading.RLock()


def _reset_live_pit_archive_cache() -> None:
    global _LIVE_PIT_ARCHIVE_KEY
    with _LIVE_PIT_ARCHIVE_LOCK:
        _LIVE_PIT_ARCHIVE_KEY = ("", -1.0)
        _LIVE_PIT_ARCHIVE_BY_SYM.clear()


def _get_live_pit_external_pools(
    symbol: str,
    at_utc: pd.Timestamp,
    htf_frame: pd.DataFrame,
) -> list:
    global _LIVE_PIT_ARCHIVE_KEY
    if liquidity_context.get_external_liquidity_pools is not _ORIG_GET_EXT_POOLS:
        raw_mock = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
        at_ts_m = pd.to_datetime(at_utc, utc=True)
        return [
            p for p in raw_mock
            if p.formed_at is None or pd.to_datetime(p.formed_at, utc=True) < at_ts_m
        ]
    cache_path = getattr(liquidity_context, "_CACHE_PATH", None)
    default_path = getattr(liquidity_context, "DEFAULT_MAP_PATH", None)
    use_archive = (
        default_path is not None
        and (cache_path is None or Path(cache_path).resolve() == Path(default_path).resolve())
    )
    if use_archive and default_path is not None:
        try:
            from .map_plan_archive import KEY_LEVELS_FILE, MapPlanArchiveIndex

            arch_dir = Path(default_path).resolve().parent / "map_plan_history"
            kl_file = arch_dir / KEY_LEVELS_FILE
            if kl_file.exists():
                cur_key = (str(kl_file), os.path.getmtime(kl_file))
                sym_up = symbol.strip().upper()
                with _LIVE_PIT_ARCHIVE_LOCK:
                    if cur_key != _LIVE_PIT_ARCHIVE_KEY:
                        _LIVE_PIT_ARCHIVE_BY_SYM.clear()
                        _LIVE_PIT_ARCHIVE_KEY = cur_key
                    if sym_up not in _LIVE_PIT_ARCHIVE_BY_SYM:
                        _LIVE_PIT_ARCHIVE_BY_SYM[sym_up] = MapPlanArchiveIndex(symbol, archive_dir=arch_dir)
                    idx = _LIVE_PIT_ARCHIVE_BY_SYM.get(sym_up)
                if idx is not None and idx.snapshot_count > 0:
                    pit_pools = idx.get_pools_at(at_utc, htf_frame=htf_frame)
                    if pit_pools is not None:
                        return pit_pools
        except Exception as pit_exc:
            _log_warn_throttled(
                f"pit_archive_{symbol}",
                "[PIT ARCHIVE WARN] Lỗi đọc map_plan_history cho %s (%s) — fallback live map.",
                symbol,
                pit_exc,
            )
    raw_pools = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
    at_ts = pd.to_datetime(at_utc, utc=True)
    return [
        p for p in raw_pools
        if p.formed_at is None or pd.to_datetime(p.formed_at, utc=True) < at_ts
    ]


_DB_FLOW_OVERRIDES_LOCK = threading.RLock()


class _ThreadSafeOverrideCache(dict):
    def __init__(self, lock: threading.RLock | None = None) -> None:
        super().__init__()
        self._lock = lock or threading.RLock()

    def __getitem__(self, key: Any) -> Any:
        with self._lock:
            return copy.deepcopy(super().__getitem__(key))

    def __setitem__(self, key: Any, value: Any) -> None:
        with self._lock:
            super().__setitem__(key, copy.deepcopy(value))

    def __delitem__(self, key: Any) -> None:
        with self._lock:
            super().__delitem__(key)

    def __contains__(self, key: object) -> bool:
        with self._lock:
            return super().__contains__(key)

    def __len__(self) -> int:
        with self._lock:
            return super().__len__()

    def get(self, key: Any, default: Any = None) -> Any:
        with self._lock:
            if super().__contains__(key):
                return copy.deepcopy(super().__getitem__(key))
            return default

    def pop(self, key: Any, *args: Any) -> Any:
        with self._lock:
            return super().pop(key, *args)

    def clear(self) -> None:
        with self._lock:
            super().clear()

    def update(self, *args: Any, **kwargs: Any) -> None:
        with self._lock:
            super().update(*args, **kwargs)

    def copy(self) -> dict[Any, Any]:
        with self._lock:
            return copy.deepcopy(dict(super().items()))


_LEGACY_JSON_LAST_GOOD: dict[str, dict[str, dict[str, Any]]] = _ThreadSafeOverrideCache(_DB_FLOW_OVERRIDES_LOCK)
_DB_FLOW_OVERRIDES_LAST_GOOD: dict[str, dict[str, dict[str, Any]]] = _ThreadSafeOverrideCache(_DB_FLOW_OVERRIDES_LOCK)


def _load_legacy_json_flow_overrides(
    root_dir: Path | None = None,
    *,
    config_paths: Sequence[Path] | None = None,
) -> dict[str, dict[str, Any]]:
    if config_paths is not None:
        paths = tuple(Path(p) for p in config_paths)
    else:
        base_root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
        paths = (
            base_root / "configs" / "flows_seed.json",
            base_root / "configs" / "extra_flows_config.json",
        )
    merged: dict[str, dict[str, Any]] = {}
    for path in paths:
        path_key = str(path.resolve())
        if not path.exists():
            _LEGACY_JSON_LAST_GOOD.pop(path_key, None)
            continue
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError(f"{path.name} is not a JSON object")
            file_map: dict[str, dict[str, Any]] = {}
            for k, v in raw.items():
                if isinstance(v, dict):
                    file_map[str(k).strip().upper()] = copy.deepcopy(v)
            _LEGACY_JSON_LAST_GOOD[path_key] = copy.deepcopy(file_map)
            merged.update(file_map)
        except Exception as exc:
            logger.error(
                "Lỗi đọc/parse cấu hình JSON %s (%s) — giữ lại bản cache hợp lệ gần nhất nếu có.",
                path,
                exc,
            )
            cached_map = _LEGACY_JSON_LAST_GOOD.get(path_key)
            if cached_map:
                merged.update(copy.deepcopy(cached_map))
    return merged


def read_db_flow_overrides_readonly(db_path: Path) -> dict[str, dict[str, Any]]:
    db_key = str(db_path.resolve())
    if not db_path.exists():
        _DB_FLOW_OVERRIDES_LAST_GOOD.pop(db_key, None)
        return {}
    uri = f"file:{db_path.resolve().as_posix()}?mode=ro"
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=5.0)
        conn.row_factory = sqlite3.Row
        has_tbl = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='experimental_flow_configs'"
        ).fetchone()
        if has_tbl is None:
            _DB_FLOW_OVERRIDES_LAST_GOOD.pop(db_key, None)
            return {}
        rows = conn.execute("SELECT flow_id, config_json FROM experimental_flow_configs").fetchall()
        prev_good = _DB_FLOW_OVERRIDES_LAST_GOOD.get(db_key, {})
        out: dict[str, dict[str, Any]] = {}
        for r in rows:
            fid_key = str(r["flow_id"] or "").strip().upper()
            try:
                parsed = json.loads(str(r["config_json"]))
                if not isinstance(parsed, dict):
                    raise ValueError(f"experimental_flow_configs[{fid_key}] is not a JSON object")
                if fid_key:
                    out[fid_key] = copy.deepcopy(parsed)
            except Exception as row_exc:
                logger.error(
                    "Lỗi parse experimental_flow_configs[%s] từ %s: %s",
                    fid_key,
                    db_path,
                    row_exc,
                )
                if fid_key in prev_good:
                    out[fid_key] = copy.deepcopy(prev_good[fid_key])
        _DB_FLOW_OVERRIDES_LAST_GOOD[db_key] = copy.deepcopy(out)
        return out
    except Exception as db_exc:
        logger.error(
            "Lỗi đọc experimental_flow_configs từ %s (%s) — dùng bản cache hợp lệ gần nhất nếu có.",
            db_path,
            db_exc,
        )
        cached_db = _DB_FLOW_OVERRIDES_LAST_GOOD.get(db_key)
        return copy.deepcopy(cached_db) if cached_db else {}
    finally:
        if conn is not None:
            conn.close()


def _normalize_flow_initial_balance_usd(val: Any) -> float:
    try:
        fval = float(val)
    except (TypeError, ValueError):
        return float(FLOW_PAPER_INITIAL_BALANCE)
    if not math.isfinite(fval) or fval <= 0.0:
        return float(FLOW_PAPER_INITIAL_BALANCE)
    if fval >= 500.0:
        return round(fval / 100.0, 2)
    return fval


def _merge_flow_config(base_cfg: ExperimentalFlowConfig, ov: dict[str, Any] | None) -> ExperimentalFlowConfig:
    base_dict = asdict(base_cfg)
    if not isinstance(ov, dict) or not ov:
        base_dict["initial_balance"] = _normalize_flow_initial_balance_usd(base_dict.get("initial_balance"))
        return ExperimentalFlowConfig(**base_dict)
    merged_dict = {**base_dict, **{k: v for k, v in ov.items() if k in base_dict}}
    merged_dict["flow_id"] = base_cfg.flow_id
    merged_dict["initial_balance"] = _normalize_flow_initial_balance_usd(merged_dict.get("initial_balance"))
    return ExperimentalFlowConfig(**merged_dict)


def load_all_flow_overrides(
    db_path: Path | None = None,
    *,
    root_dir: Path | None = None,
    config_paths: Sequence[Path] | None = None,
) -> dict[str, dict[str, Any]]:
    base_root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
    target_db = Path(db_path) if db_path is not None else (
        DEFAULT_PAPER_DB_PATH if root_dir is None else (base_root / "data" / "paper_trading.sqlite3")
    )
    legacy_ov = _load_legacy_json_flow_overrides(base_root, config_paths=config_paths)
    db_ov = read_db_flow_overrides_readonly(target_db)
    all_ids = set(legacy_ov) | set(db_ov)
    return {fid: {**legacy_ov.get(fid, {}), **db_ov.get(fid, {})} for fid in all_ids}


def resolve_effective_flow_configs(
    *,
    db_path: Path | None = None,
    root_dir: Path | None = None,
    config_paths: Sequence[Path] | None = None,
) -> list[ExperimentalFlowConfig]:
    overrides = load_all_flow_overrides(
        db_path=db_path,
        root_dir=root_dir,
        config_paths=config_paths,
    )
    return [_merge_flow_config(base_cfg, overrides.get(base_cfg.flow_id)) for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS]


def resolve_live_account(executor: Any) -> dict[str, Any]:
    fail = {"ok": False, "balance": None, "equity": None, "currency": None}
    if executor is None:
        return {**fail, "error": "Chưa có Live executor"}
    snap_fn = getattr(executor, "live_account_snapshot", None)
    if callable(snap_fn):
        try:
            snap = snap_fn()
            if isinstance(snap, dict):
                return snap
        except Exception as exc:
            return {**fail, "error": f"Lỗi đọc tài khoản MT5: {exc}"}
    try:
        summary = executor.account_summary()
        return {
            "ok": True,
            "error": None,
            "balance": float(summary.balance),
            "equity": float(summary.equity),
            "currency": None,
        }
    except Exception as exc:
        return {**fail, "error": f"Lỗi đọc tài khoản: {exc}"}


def evaluate_range_mean_reversion_signal(
    *,
    trig_df: pd.DataFrame,
    setup_df: pd.DataFrame,
    macro_df: pd.DataFrame,
    d1_df: pd.DataFrame | None = None,
    max_macro_adx: float = 25.0,
    max_setup_adx: float = 32.0,
    bb_period: int = 20,
    bb_std: float = 2.0,
    min_setup_e21_stretch_atr: float = 1.2,
    d1_trend_align_adx: float | None = 25.0,
    rsi_period: int = 14,
    require_sweep_confirm: bool = False,
    sweep_lookback_bars: int = 4,
) -> tuple[str | None, SMCZone | None, str]:
    if len(trig_df) < 30 or len(setup_df) < max(bb_period + 5, 30) or len(macro_df) < 30:
        return None, None, "Chờ đủ dữ liệu nến đa khung"

    m_adx_s = adx(macro_df, period=14)
    s_adx_s = adx(setup_df, period=14)
    m_adx = float(m_adx_s.iloc[-1]) if not m_adx_s.empty else float("nan")
    s_adx = float(s_adx_s.iloc[-1]) if not s_adx_s.empty else float("nan")
    if not math.isfinite(m_adx) or m_adx > float(max_macro_adx):
        return None, None, f"ADX {macro_df.attrs.get('tf', 'Macro')}={m_adx:.1f} (> {max_macro_adx:.1f}) — thị trường đang có xu hướng"
    if not math.isfinite(s_adx) or s_adx > float(max_setup_adx):
        return None, None, f"ADX Setup={s_adx:.1f} (> {max_setup_adx:.1f}) — xung lực ngắn hạn còn mạnh"

    s_close = setup_df["close"].astype(float)
    s_e21 = float(ema(s_close, 21).iloc[-1])
    s_atr = float(atr(setup_df, period=14).iloc[-1])
    s_ma = float(s_close.rolling(int(bb_period)).mean().iloc[-1])
    s_sd = float(s_close.rolling(int(bb_period)).std().iloc[-1])
    if not (math.isfinite(s_e21) and math.isfinite(s_atr) and s_atr > 0 and math.isfinite(s_ma) and math.isfinite(s_sd)):
        return None, None, "Chờ dữ liệu chỉ báo Setup hợp lệ"
    bb_up = s_ma + float(bb_std) * s_sd
    bb_lo = s_ma - float(bb_std) * s_sd

    cur_atr = float(atr(trig_df, period=14).iloc[-1])
    if not math.isfinite(cur_atr) or cur_atr <= 0:
        return None, None, "Chờ ATR Trigger hợp lệ"

    row = trig_df.iloc[-1]
    prev = trig_df.iloc[-2]
    o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
    po, ph, pl, pc = float(prev["open"]), float(prev["high"]), float(prev["low"]), float(prev["close"])
    if not all(math.isfinite(v) for v in (o, h, l, c, po, ph, pl, pc)):
        return None, None, "Chờ dữ liệu nến Trigger hợp lệ"

    lookback = max(4, int(sweep_lookback_bars)) if require_sweep_confirm else 4
    recent_hi = float(trig_df["high"].tail(lookback).max())
    recent_lo = float(trig_df["low"].tail(lookback).min())
    stretch_up = (recent_hi - s_e21) / s_atr
    stretch_dn = (s_e21 - recent_lo) / s_atr
    rsi_now = float(wilder_rsi(trig_df["close"].astype(float), int(rsi_period)).iloc[-1])

    side: str | None = None
    if require_sweep_confirm:
        swings = confirmed_swings(trig_df.iloc[:-1], left=2, right=2)
        hi_sw = [sw.price for sw in swings if sw.kind == "high" and sw.index < len(trig_df) - lookback]
        lo_sw = [sw.price for sw in swings if sw.kind == "low" and sw.index < len(trig_df) - lookback]
        if recent_hi >= bb_up and stretch_up >= float(min_setup_e21_stretch_atr) and c < bb_up and c < o:
            if bool(hi_sw) and recent_hi > hi_sw[-1]:
                side = "sell"
        elif recent_lo <= bb_lo and stretch_dn >= float(min_setup_e21_stretch_atr) and c > bb_lo and c > o:
            if bool(lo_sw) and recent_lo < lo_sw[-1]:
                side = "buy"
    else:
        if recent_hi >= bb_up and stretch_up >= float(min_setup_e21_stretch_atr) and c < bb_up and c < o:
            if (c < min(po, pc) and (o - c) >= 0.45 * cur_atr) or (
                math.isfinite(rsi_now) and rsi_now >= 60.0 and (o - c) >= 0.5 * cur_atr
            ):
                side = "sell"
        elif recent_lo <= bb_lo and stretch_dn >= float(min_setup_e21_stretch_atr) and c > bb_lo and c > o:
            if (c > max(po, pc) and (c - o) >= 0.45 * cur_atr) or (
                math.isfinite(rsi_now) and rsi_now <= 40.0 and (c - o) >= 0.5 * cur_atr
            ):
                side = "buy"

    if side is None:
        return None, None, f"Chờ chạm biên BB({bb_std:.1f}) & nến đảo chiều | ADX4={m_adx:.1f}, ADX1={s_adx:.1f}"

    if d1_trend_align_adx is not None and d1_df is not None and len(d1_df) >= 25:
        d_adx_s = adx(d1_df, period=14)
        d_adx = float(d_adx_s.iloc[-1]) if not d_adx_s.empty else float("nan")
        d_c = float(d1_df["close"].astype(float).iloc[-1])
        d_e21 = float(ema(d1_df["close"].astype(float), 21).iloc[-1])
        if math.isfinite(d_adx) and d_adx > float(d1_trend_align_adx):
            if side == "buy" and d_c < d_e21:
                return None, None, f"Khiên 1D (ADX={d_adx:.1f} > {d1_trend_align_adx:.0f}): chặn BUY ngược EMA21 1D"
            if side == "sell" and d_c > d_e21:
                return None, None, f"Khiên 1D (ADX={d_adx:.1f} > {d1_trend_align_adx:.0f}): chặn SELL ngược EMA21 1D"

    room = (c - s_e21) if side == "sell" else (s_e21 - c)
    if room < 1.2 * cur_atr:
        return None, None, f"Không đủ dư địa về EMA21 Setup ({room:.1f} < {1.2 * cur_atr:.1f})"

    ts_col = trig_df["datetime"].iloc[-1] if "datetime" in trig_df.columns else pd.Timestamp.now(tz="UTC")
    z = SMCZone(
        lower=min(l, pl) if side == "buy" else min(o, c),
        upper=max(o, c) if side == "buy" else max(h, ph),
        side=side,
        kind="range_mean_reversion",
        formed_at=ts_col,
    )
    return side, z, "OK"


@dataclass
class ExperimentalFlowConfig:
    flow_id: str
    name: str
    poi_kind: str
    symbol: str = "XAUUSDc"
    enabled: bool = True
    trigger_tf: str = "9min"
    setup_tf: str = "45min"
    macro_tf: str = "3h"
    displacement_mult: float = 0.50
    buffer_atr_mult: float = 0.80
    swing_left: int = 2
    primary_rr: float = PRIMARY_RR
    max_chase_atr: float = L1_MAX_CHASE_ATR
    max_mss_body_atr: float = L1_MAX_MSS_BODY_ATR
    zone_ttl_bars: int = 48
    retest_window_bars: int = 12
    min_penetration_atr: float = 0.04
    max_penetration_atr: float = 0.85
    min_wick_body_ratio: float = 1.25
    min_body_ratio: float = 0.55
    retest_tol_atr: float = 0.25
    eqh_tolerance_atr: float = 0.12
    allow_counter_setup: bool = True
    min_pool_score: float = 0.0
    exclude_htf_swing: bool = False
    breakout_lookback: int = 20
    max_box_width_atr: float | None = None
    macro_swing_left: int | None = None
    min_stretch_atr: float = 0.0
    max_macro_e21_overshoot_atr: float | None = None
    max_macro_e21_counter_atr: float | None = None
    counter_htf_min_macro_stretch_atr: float | None = None
    max_setup_e21_stretch_atr: float | None = None
    failed_pool_cooldown_hours: float = 0.0
    min_opposing_htf_ob_room_r: float | None = None
    htf_bias_tf: str | None = None
    rsi_period: int = 14
    div_lookback_bars: int = 60
    min_rsi_diff: float = 2.0
    rsi_extreme_low: float = 38.0
    rsi_extreme_high: float = 62.0
    min_rsi_mid_cool: float = 6.0
    allow_double_sweep: bool = False
    max_macro_adx: float | None = None
    max_setup_adx: float | None = None
    bb_period: int = 20
    bb_std: float = 2.0
    min_setup_e21_stretch_atr: float = 1.2
    d1_trend_align_adx: float | None = None
    london_ny_only: bool = False
    asia_weekend_only: bool = False
    require_sweep_confirm: bool = False
    sweep_lookback_bars: int = 4
    same_side_sl_cooldown_hours: float = 0.0
    session_start_utc: int | None = None
    session_end_utc: int | None = None
    late_session_start_utc: int | None = None
    late_session_max_setup_e21_stretch_atr: float | None = None
    align_setup_bias: bool = False
    buffer_cap_atr: float | None = None
    sl_min_dist: float | None = None
    sl_max_dist: float | None = None
    max_sl_atr: float | None = None
    max_sl_chase_atr: float | None = None
    tp_floor: float | None = None
    tp_ceiling: float | None = None
    ob_only: bool = False
    composite_poi: bool = False
    enable_fvg_inducement_shield: bool = True
    weekend_require_mss: bool = False
    trigger_invalidation: bool = False
    min_opposing_rr: float | None = None
    max_opposing_rr: float | None = None
    tp_mode: str = "legacy_rr"
    min_effective_rr: float = 1.22
    max_dol_rr_cap: float = 1.90
    outward_extra_rr: float = 0.28
    dol_front_run_atr: float = 0.11
    wall_front_pad_atr: float = 0.15
    inward_min_score: float = 2.50
    outward_min_score: float = 2.00
    hard_wall_min_rr: float = 0.85
    block_on_4h_ob_wall: bool = True
    db_path: str = "data/xau_x6_paper_trading.sqlite3"
    initial_balance: float = 40.0
    live_mode: bool = False

    def __post_init__(self) -> None:
        if self.poi_kind == "ema_pullback":
            self.align_setup_bias = True


def check_late_session_setup_e21_exhaustion(
    setup_df: pd.DataFrame,
    ref_price: float,
    side: str,
    bar_close_utc: pd.Timestamp,
    late_session_start_utc: int | None,
    max_setup_e21_stretch_atr: float | None,
) -> tuple[bool, float | None]:
    if late_session_start_utc is None or max_setup_e21_stretch_atr is None:
        return False, None
    if bar_close_utc is None:
        return False, None
    ts_bc = pd.Timestamp(bar_close_utc)
    if pd.isna(ts_bc):
        return False, None
    ts_utc = ts_bc.tz_convert("UTC") if ts_bc.tzinfo is not None else ts_bc.tz_localize("UTC")
    if int(ts_utc.hour) < int(late_session_start_utc):
        return False, None
    if setup_df is None or len(setup_df) < 21:
        return False, None
    ref_f = float(ref_price)
    if not math.isfinite(ref_f):
        return False, None
    s_closes = setup_df["close"].astype(float)
    e21 = float(s_closes.ewm(span=21, adjust=False).mean().iloc[-1])
    s_atr = float(atr(setup_df, period=14).iloc[-1])
    if not math.isfinite(e21) or not math.isfinite(s_atr) or s_atr <= 0:
        return False, None
    side_norm = str(side).strip().lower()
    if side_norm == "sell":
        stretch = (e21 - ref_f) / s_atr
    elif side_norm == "buy":
        stretch = (ref_f - e21) / s_atr
    else:
        return False, None
    return bool(stretch > float(max_setup_e21_stretch_atr)), stretch


FlowConfig = ExperimentalFlowConfig


DEFAULT_XAU_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    ExperimentalFlowConfig(
        flow_id="X1",
        name="XAU X1: Strong OB POI Retest (5m/1h/4h · Âu–Mỹ)",
        poi_kind="smc_poi_stack",
        symbol="XAUUSDc",
        trigger_tf="5min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.55,
        buffer_atr_mult=0.70,
        swing_left=2,
        primary_rr=1.6,
        max_chase_atr=2.0,
        max_penetration_atr=0.85,
        min_wick_body_ratio=1.25,
        eqh_tolerance_atr=0.12,
        london_ny_only=True,
        align_setup_bias=True,
        ob_only=True,
        composite_poi=False,
        enable_fvg_inducement_shield=False,
        weekend_require_mss=False,
        sl_min_dist=10.0,
        sl_max_dist=22.0,
        tp_floor=15.0,
        tp_ceiling=34.0,
        db_path="data/xau_x1_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X2",
        name="XAU X2: Liquidity Breakout (5m/15m/1h · Âu–Mỹ)",
        poi_kind="liq_breakout",
        symbol="XAUUSDc",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        displacement_mult=0.60,
        min_body_ratio=0.65,
        buffer_atr_mult=0.90,
        swing_left=2,
        primary_rr=1.35,
        min_penetration_atr=0.10,
        max_chase_atr=0.80,
        eqh_tolerance_atr=0.12,
        min_pool_score=2.5,
        exclude_htf_swing=True,
        london_ny_only=True,
        align_setup_bias=True,
        buffer_cap_atr=1.15,
        sl_min_dist=10.5,
        sl_max_dist=24.0,
        max_sl_atr=4.0,
        max_sl_chase_atr=4.2,
        tp_floor=13.5,
        tp_ceiling=35.0,
        htf_bias_tf="2h",
        tp_mode="tiered_clear_path_dol",
        db_path="data/xau_x2_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X3",
        name="XAU X3: Broken Liquidity S/R Flip (15m/1h/4h · Âu–Mỹ)",
        poi_kind="liq_flip_retest",
        symbol="XAUUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.80,
        swing_left=2,
        primary_rr=1.40,
        retest_window_bars=16,
        min_penetration_atr=0.02,
        retest_tol_atr=0.25,
        max_penetration_atr=0.60,
        max_chase_atr=0.85,
        eqh_tolerance_atr=0.12,
        min_pool_score=3.0,
        exclude_htf_swing=True,
        london_ny_only=True,
        align_setup_bias=False,
        buffer_cap_atr=0.85,
        sl_min_dist=10.0,
        sl_max_dist=26.0,
        max_sl_atr=2.6,
        max_sl_chase_atr=3.4,
        tp_floor=14.0,
        tp_ceiling=38.0,
        db_path="data/xau_x3_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X4",
        name="XAU X4: Breaker OB Retest (5m/1h/4h · Âu–Mỹ)",
        poi_kind="breaker_ob",
        symbol="XAUUSDc",
        trigger_tf="5min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.55,
        buffer_atr_mult=0.70,
        swing_left=2,
        primary_rr=1.6,
        max_chase_atr=2.5,
        max_mss_body_atr=1.65,
        zone_ttl_bars=48,
        retest_window_bars=12,
        london_ny_only=True,
        align_setup_bias=False,
        min_opposing_htf_ob_room_r=0.90,
        sl_min_dist=10.0,
        sl_max_dist=22.0,
        tp_floor=15.0,
        tp_ceiling=34.0,
        db_path="data/xau_x4_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X5",
        name="XAU X5: Key Liquidity SFP (15m/1h/4h)",
        poi_kind="key_liquidity_sfp",
        symbol="XAUUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.55,
        buffer_atr_mult=0.55,
        swing_left=4,
        primary_rr=1.6,
        min_penetration_atr=0.04,
        max_penetration_atr=0.85,
        min_wick_body_ratio=1.25,
        eqh_tolerance_atr=0.12,
        allow_counter_setup=True,
        min_pool_score=3.0,
        exclude_htf_swing=True,
        max_macro_adx=25.0,
        london_ny_only=False,
        db_path="data/xau_x5_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X6",
        name="XAU X6: Liquidity SFP Scalp (3m/9m/45m)",
        poi_kind="sfp_sweep",
        symbol="XAUUSDc",
        trigger_tf="3min",
        setup_tf="9min",
        macro_tf="45min",
        buffer_atr_mult=1.15,
        swing_left=3,
        primary_rr=1.30,
        min_penetration_atr=0.04,
        max_penetration_atr=0.85,
        min_wick_body_ratio=1.25,
        eqh_tolerance_atr=0.12,
        allow_counter_setup=True,
        min_pool_score=3.0,
        exclude_htf_swing=True,
        buffer_cap_atr=1.35,
        sl_min_dist=12.0,
        sl_max_dist=25.0,
        max_sl_atr=4.5,
        max_sl_chase_atr=5.5,
        tp_floor=15.0,
        tp_ceiling=32.5,
        db_path="data/xau_x6_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X7",
        name="XAU X7: Trend EMA21 Pullback (15m/1h/4h)",
        poi_kind="ema_pullback",
        symbol="XAUUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.60,
        buffer_atr_mult=0.55,
        swing_left=2,
        primary_rr=1.40,
        max_mss_body_atr=3.00,
        london_ny_only=True,
        align_setup_bias=True,
        late_session_start_utc=15,
        late_session_max_setup_e21_stretch_atr=1.5,
        tp_floor=10.5,
        tp_ceiling=28.0,
        tp_mode="tiered_clear_path_dol",
        db_path="data/xau_x7_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X8",
        name="XAU X8: Range Breakout-20 Aligned (15m/1h/4h)",
        poi_kind="range_breakout",
        symbol="XAUUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.55,
        swing_left=3,
        primary_rr=1.5,
        max_chase_atr=1.00,
        breakout_lookback=20,
        london_ny_only=True,
        align_setup_bias=True,
        db_path="data/xau_x8_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X9",
        name="XAU X9: ICT Unicorn Breaker+FVG (5m/1h/4h)",
        poi_kind="unicorn",
        symbol="XAUUSDc",
        trigger_tf="5min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.55,
        buffer_atr_mult=0.50,
        swing_left=2,
        primary_rr=1.80,
        max_chase_atr=2.5,
        max_mss_body_atr=1.65,
        zone_ttl_bars=48,
        retest_window_bars=12,
        london_ny_only=True,
        align_setup_bias=False,
        sl_min_dist=10.0,
        sl_max_dist=22.0,
        tp_floor=15.0,
        tp_ceiling=34.0,
        db_path="data/xau_x9_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X10",
        name="XAU X10: 2022 ICT Model 9m Sweep -> 3m FVG (3m/9m/45m)",
        poi_kind="ict_2022",
        symbol="XAUUSDc",
        trigger_tf="3min",
        setup_tf="9min",
        macro_tf="45min",
        displacement_mult=0.50,
        buffer_atr_mult=0.50,
        swing_left=3,
        primary_rr=1.80,
        max_chase_atr=2.5,
        max_mss_body_atr=1.65,
        london_ny_only=True,
        session_start_utc=6,
        session_end_utc=14,
        align_setup_bias=True,
        sl_min_dist=10.0,
        sl_max_dist=22.0,
        tp_floor=15.0,
        tp_ceiling=34.0,
        tp_mode="tiered_clear_path_dol",
        db_path="data/xau_x10_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="X11",
        name="XAU X11: ICT Silver Bullet Killzone FVG (5m/1h/4h · LDN/NY)",
        poi_kind="silver_bullet",
        symbol="XAUUSDc",
        trigger_tf="5min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.45,
        buffer_atr_mult=0.55,
        swing_left=2,
        primary_rr=1.60,
        max_chase_atr=2.0,
        max_mss_body_atr=1.65,
        london_ny_only=True,
        align_setup_bias=False,
        sl_min_dist=10.0,
        sl_max_dist=22.0,
        tp_floor=15.0,
        tp_ceiling=34.0,
        tp_mode="tiered_clear_path_dol",
        db_path="data/xau_x11_paper_trading.sqlite3",
        live_mode=False,
    ),
)

DEFAULT_BTC_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    ExperimentalFlowConfig(
        flow_id="B1",
        name="BTC B1: 3-Zone POI Stack (5m/1h/4h)",
        poi_kind="smc_poi_stack",
        symbol="BTCUSDc",
        trigger_tf="5min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.80,
        buffer_atr_mult=0.95,
        swing_left=3,
        primary_rr=1.6,
        max_chase_atr=3.5,
        max_penetration_atr=1.00,
        min_wick_body_ratio=1.20,
        eqh_tolerance_atr=0.12,
        align_setup_bias=True,
        ob_only=False,
        composite_poi=False,
        enable_fvg_inducement_shield=True,
        weekend_require_mss=True,
        trigger_invalidation=True,
        max_macro_e21_counter_atr=0.25,
        buffer_cap_atr=1.15,
        sl_min_dist=420.0,
        sl_max_dist=1000.0,
        max_sl_atr=4.2,
        max_sl_chase_atr=5.5,
        tp_floor=672.0,
        tp_ceiling=1750.0,
        db_path="data/btc_b1_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B2",
        name="BTC B2: Trend EMA21 Pullback (15m/1h/4h)",
        poi_kind="ema_pullback",
        symbol="BTCUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.70,
        swing_left=3,
        primary_rr=1.6,
        max_mss_body_atr=1.60,
        london_ny_only=False,
        align_setup_bias=True,
        max_macro_e21_counter_atr=0.25,
        min_opposing_htf_ob_room_r=0.87,
        buffer_cap_atr=0.85,
        sl_min_dist=420.0,
        sl_max_dist=1150.0,
        max_sl_atr=2.8,
        max_sl_chase_atr=4.5,
        tp_floor=700.0,
        tp_ceiling=1900.0,
        tp_mode="tiered_clear_path_dol",
        db_path="data/btc_b2_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B3",
        name="BTC B3: OB Breaker (5m/15m/1h)",
        poi_kind="breaker_ob",
        symbol="BTCUSDc",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        displacement_mult=0.60,
        buffer_atr_mult=0.80,
        swing_left=3,
        primary_rr=1.6,
        london_ny_only=False,
        align_setup_bias=False,
        max_macro_e21_counter_atr=0.25,
        buffer_cap_atr=1.00,
        sl_min_dist=420.0,
        sl_max_dist=1050.0,
        max_sl_atr=3.4,
        max_sl_chase_atr=4.8,
        tp_floor=700.0,
        tp_ceiling=1800.0,
        db_path="data/btc_b3_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B4",
        name="BTC B4: V-Reversal Breakout (15m/1h ngược 4h)",
        poi_kind="v_reversal_breakout",
        symbol="BTCUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.75,
        swing_left=2,
        macro_swing_left=3,
        primary_rr=1.6,
        max_chase_atr=1.20,
        breakout_lookback=18,
        min_stretch_atr=1.0,
        max_macro_e21_overshoot_atr=0.55,
        min_opposing_htf_ob_room_r=0.6,
        london_ny_only=False,
        align_setup_bias=False,
        counter_htf_min_macro_stretch_atr=1.5,
        buffer_cap_atr=0.85,
        sl_min_dist=420.0,
        sl_max_dist=1150.0,
        max_sl_atr=2.8,
        max_sl_chase_atr=4.5,
        tp_floor=700.0,
        tp_ceiling=1900.0,
        tp_mode="tiered_clear_path_dol",
        db_path="data/btc_b4_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B5",
        name="BTC B5: Swing-Sweep RSI Div (15m/1h/4h)",
        poi_kind="swing_sweep_div",
        symbol="BTCUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.75,
        swing_left=2,
        primary_rr=1.6,
        min_penetration_atr=0.05,
        max_penetration_atr=0.90,
        min_wick_body_ratio=1.20,
        rsi_period=14,
        div_lookback_bars=60,
        min_rsi_diff=2.0,
        rsi_extreme_low=30.0,
        rsi_extreme_high=70.0,
        min_rsi_mid_cool=6.0,
        london_ny_only=False,
        align_setup_bias=False,
        counter_htf_min_macro_stretch_atr=1.5,
        buffer_cap_atr=0.85,
        sl_min_dist=420.0,
        sl_max_dist=1150.0,
        max_sl_atr=2.8,
        max_sl_chase_atr=4.5,
        tp_floor=700.0,
        tp_ceiling=1900.0,
        db_path="data/btc_b5_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B6",
        name="BTC B6: Liquidity Breakout (15m/1h/4h · 24/7)",
        poi_kind="liq_breakout",
        symbol="BTCUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.60,
        min_body_ratio=0.55,
        buffer_atr_mult=0.80,
        swing_left=3,
        primary_rr=1.60,
        min_penetration_atr=0.08,
        max_chase_atr=0.85,
        eqh_tolerance_atr=0.12,
        min_pool_score=2.75,
        exclude_htf_swing=True,
        max_setup_e21_stretch_atr=2.0,
        failed_pool_cooldown_hours=12.0,
        london_ny_only=False,
        align_setup_bias=False,
        counter_htf_min_macro_stretch_atr=1.5,
        buffer_cap_atr=0.85,
        sl_min_dist=420.0,
        sl_max_dist=1150.0,
        max_sl_atr=2.8,
        max_sl_chase_atr=3.4,
        tp_floor=620.0,
        tp_ceiling=1850.0,
        tp_mode="tiered_clear_path_dol",
        db_path="data/btc_b6_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B7",
        name="BTC B7: Broken Liquidity S/R Flip (5m/15m/1h · 24/7)",
        poi_kind="liq_flip_retest",
        symbol="BTCUSDc",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        displacement_mult=0.50,
        buffer_atr_mult=0.50,
        swing_left=3,
        primary_rr=1.45,
        retest_window_bars=16,
        min_penetration_atr=0.08,
        retest_tol_atr=0.25,
        max_penetration_atr=0.60,
        max_chase_atr=0.85,
        eqh_tolerance_atr=0.12,
        min_pool_score=2.90,
        exclude_htf_swing=False,
        min_opposing_htf_ob_room_r=0.90,
        london_ny_only=False,
        align_setup_bias=True,
        buffer_cap_atr=1.05,
        sl_min_dist=380.0,
        sl_max_dist=950.0,
        max_sl_atr=3.6,
        max_sl_chase_atr=4.0,
        tp_floor=520.0,
        tp_ceiling=1550.0,
        db_path="data/btc_b7_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B8",
        name="BTC B8: Liquidity SFP Scalp (3m/9m/1h · 24/7)",
        poi_kind="sfp_sweep",
        symbol="BTCUSDc",
        trigger_tf="3min",
        setup_tf="9min",
        macro_tf="1h",
        buffer_atr_mult=1.00,
        swing_left=3,
        primary_rr=1.35,
        min_penetration_atr=0.04,
        max_penetration_atr=0.85,
        min_wick_body_ratio=1.25,
        eqh_tolerance_atr=0.12,
        allow_counter_setup=True,
        min_pool_score=2.75,
        exclude_htf_swing=True,
        london_ny_only=False,
        align_setup_bias=False,
        buffer_cap_atr=1.35,
        sl_min_dist=380.0,
        sl_max_dist=950.0,
        max_sl_atr=4.2,
        max_sl_chase_atr=5.0,
        tp_floor=520.0,
        tp_ceiling=1550.0,
        db_path="data/btc_b8_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B9",
        name="BTC B9: Range Breakout-20 Aligned (15m/1h/4h · 24/7)",
        poi_kind="range_breakout",
        symbol="BTCUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.65,
        swing_left=3,
        primary_rr=1.50,
        max_chase_atr=1.00,
        breakout_lookback=20,
        max_box_width_atr=4.20,
        max_setup_e21_stretch_atr=2.40,
        min_opposing_htf_ob_room_r=0.80,
        london_ny_only=False,
        align_setup_bias=True,
        buffer_cap_atr=0.85,
        sl_min_dist=420.0,
        sl_max_dist=1150.0,
        max_sl_atr=2.8,
        max_sl_chase_atr=4.2,
        tp_floor=650.0,
        tp_ceiling=1850.0,
        db_path="data/btc_b9_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B10",
        name="BTC B10: Range Mean-Reversion (15m/1h/4h · D1 Guard)",
        poi_kind="range_mean_reversion",
        symbol="BTCUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        buffer_atr_mult=0.75,
        swing_left=3,
        primary_rr=1.40,
        max_macro_adx=25.0,
        max_setup_adx=32.0,
        bb_period=20,
        bb_std=2.0,
        min_setup_e21_stretch_atr=1.2,
        d1_trend_align_adx=25.0,
        min_opposing_htf_ob_room_r=1.0,
        london_ny_only=False,
        asia_weekend_only=True,
        require_sweep_confirm=True,
        sweep_lookback_bars=8,
        same_side_sl_cooldown_hours=12.0,
        align_setup_bias=False,
        buffer_cap_atr=0.95,
        sl_min_dist=400.0,
        sl_max_dist=1100.0,
        max_sl_atr=3.2,
        max_sl_chase_atr=4.5,
        tp_floor=560.0,
        tp_ceiling=1700.0,
        db_path="data/btc_b10_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B11",
        name="BTC B11: ICT Unicorn Breaker+FVG (3m/9m/1h · 24/7)",
        poi_kind="unicorn",
        symbol="BTCUSDc",
        trigger_tf="3min",
        setup_tf="9min",
        macro_tf="1h",
        displacement_mult=0.79,
        buffer_atr_mult=0.50,
        swing_left=2,
        primary_rr=1.60,
        max_chase_atr=2.5,
        max_mss_body_atr=1.65,
        zone_ttl_bars=48,
        retest_window_bars=12,
        london_ny_only=False,
        align_setup_bias=False,
        sl_min_dist=420.0,
        sl_max_dist=1000.0,
        tp_floor=672.0,
        tp_ceiling=1750.0,
        db_path="data/btc_b11_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B12",
        name="BTC B12: ICT OTE 0.62-0.79 + POI Confluence (5m/15m/1h · 24/7)",
        poi_kind="ote_confluence",
        symbol="BTCUSDc",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        displacement_mult=0.42,
        buffer_atr_mult=0.75,
        swing_left=2,
        primary_rr=1.60,
        max_chase_atr=1.8,
        max_mss_body_atr=1.65,
        zone_ttl_bars=48,
        retest_window_bars=12,
        london_ny_only=False,
        align_setup_bias=True,
        sl_min_dist=420.0,
        sl_max_dist=1000.0,
        tp_floor=672.0,
        tp_ceiling=1750.0,
        db_path="data/btc_b12_paper_trading.sqlite3",
        live_mode=False,
    ),
)

DEFAULT_USTEC_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    ExperimentalFlowConfig(
        flow_id="T1",
        name="USTEC T1: Swing-Sweep RSI Div (5m/15m/1h · 06–13 UTC)",
        poi_kind="swing_sweep_div",
        symbol="USTECc",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        displacement_mult=0.50,
        buffer_atr_mult=0.85,
        swing_left=2,
        primary_rr=1.35,
        min_penetration_atr=0.05,
        max_penetration_atr=0.90,
        min_wick_body_ratio=1.20,
        eqh_tolerance_atr=0.12,
        rsi_period=14,
        div_lookback_bars=60,
        min_rsi_diff=2.0,
        rsi_extreme_low=38.0,
        rsi_extreme_high=62.0,
        min_rsi_mid_cool=6.0,
        allow_double_sweep=True,
        london_ny_only=True,
        session_start_utc=6,
        session_end_utc=13,
        align_setup_bias=False,
        buffer_cap_atr=1.0,
        sl_min_dist=38.0,
        sl_max_dist=130.0,
        max_sl_atr=3.6,
        max_sl_chase_atr=5.2,
        tp_floor=50.0,
        tp_ceiling=220.0,
        db_path="data/ustec_t1_paper_trading.sqlite3",
        live_mode=True,
    ),
)

DEFAULT_USOIL_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    ExperimentalFlowConfig(
        flow_id="O1",
        name="USOIL O1: V-Reversal Breakout (5m/15m/1h · 13–20 UTC)",
        poi_kind="v_reversal_breakout",
        symbol="USOILc",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        displacement_mult=0.50,
        buffer_atr_mult=0.80,
        swing_left=2,
        macro_swing_left=3,
        primary_rr=1.30,
        max_chase_atr=0.80,
        breakout_lookback=18,
        min_stretch_atr=1.0,
        max_macro_e21_overshoot_atr=0.45,
        london_ny_only=True,
        session_start_utc=13,
        session_end_utc=20,
        align_setup_bias=False,
        buffer_cap_atr=1.0,
        sl_min_dist=0.26,
        sl_max_dist=0.85,
        max_sl_atr=3.6,
        max_sl_chase_atr=3.6,
        tp_floor=0.33,
        tp_ceiling=1.38,
        db_path="data/usoil_o1_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="O2",
        name="USOIL O2: Liquidity Breakout (5m/15m/1h · Âu–Mỹ)",
        poi_kind="liq_breakout",
        symbol="USOILc",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        displacement_mult=0.55,
        min_body_ratio=0.55,
        buffer_atr_mult=0.60,
        swing_left=2,
        primary_rr=1.40,
        min_penetration_atr=0.08,
        max_chase_atr=0.85,
        eqh_tolerance_atr=0.12,
        min_pool_score=2.85,
        exclude_htf_swing=True,
        london_ny_only=True,
        align_setup_bias=True,
        buffer_cap_atr=1.0,
        sl_min_dist=0.26,
        sl_max_dist=0.85,
        max_sl_atr=4.0,
        max_sl_chase_atr=4.8,
        tp_floor=0.38,
        tp_ceiling=1.65,
        htf_bias_tf="4h",
        db_path="data/usoil_o2_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="O3",
        name="USOIL O3: Breaker OB Retest (5m/15m/1h · 12–20 UTC)",
        poi_kind="breaker_ob",
        symbol="USOILc",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        displacement_mult=0.50,
        buffer_atr_mult=0.70,
        swing_left=2,
        primary_rr=1.50,
        max_chase_atr=2.5,
        london_ny_only=True,
        session_start_utc=12,
        session_end_utc=20,
        align_setup_bias=False,
        buffer_cap_atr=1.0,
        sl_min_dist=0.26,
        sl_max_dist=0.85,
        max_sl_atr=3.6,
        max_sl_chase_atr=4.2,
        tp_floor=0.38,
        tp_ceiling=1.65,
        db_path="data/usoil_o3_paper_trading.sqlite3",
        live_mode=False,
    ),
)

DEFAULT_EUR_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    ExperimentalFlowConfig(
        flow_id="E1",
        name="EUR E1: Key Liquidity SFP (30m/1h/4h · Âu–Mỹ)",
        poi_kind="key_liquidity_sfp",
        symbol="EURUSDc",
        trigger_tf="30min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.80,
        swing_left=2,
        primary_rr=1.6,
        min_penetration_atr=0.04,
        max_penetration_atr=1.00,
        min_wick_body_ratio=1.20,
        eqh_tolerance_atr=0.12,
        allow_counter_setup=False,
        min_pool_score=2.5,
        exclude_htf_swing=False,
        htf_bias_tf="1d",
        max_setup_adx=22.5,
        london_ny_only=True,
        db_path="data/eur_e1_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="E2",
        name="EUR E2: Liquidity Breakout (15m/1h/4h · Âu–Mỹ)",
        poi_kind="liq_breakout",
        symbol="EURUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.55,
        min_body_ratio=0.55,
        buffer_atr_mult=0.60,
        swing_left=2,
        primary_rr=1.40,
        min_penetration_atr=0.08,
        max_chase_atr=0.85,
        eqh_tolerance_atr=0.12,
        min_pool_score=2.85,
        exclude_htf_swing=True,
        london_ny_only=True,
        align_setup_bias=True,
        buffer_cap_atr=1.0,
        sl_min_dist=0.0012,
        sl_max_dist=0.0030,
        max_sl_atr=3.2,
        max_sl_chase_atr=4.0,
        tp_floor=0.0016,
        tp_ceiling=0.0056,
        db_path="data/eur_e2_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="E3",
        name="EUR E3: Broken Liquidity S/R Flip (15m/1h/4h · Âu–Mỹ)",
        poi_kind="liq_flip_retest",
        symbol="EURUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.60,
        swing_left=2,
        primary_rr=1.40,
        retest_window_bars=16,
        min_penetration_atr=0.08,
        retest_tol_atr=0.25,
        max_penetration_atr=0.60,
        max_chase_atr=0.85,
        eqh_tolerance_atr=0.12,
        min_pool_score=2.85,
        exclude_htf_swing=True,
        london_ny_only=True,
        align_setup_bias=False,
        buffer_cap_atr=1.0,
        sl_min_dist=0.0012,
        sl_max_dist=0.0030,
        max_sl_atr=3.2,
        max_sl_chase_atr=4.0,
        tp_floor=0.0016,
        tp_ceiling=0.0056,
        db_path="data/eur_e3_paper_trading.sqlite3",
        live_mode=False,
    ),
)

DEFAULT_GBP_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    ExperimentalFlowConfig(
        flow_id="G1",
        name="GBP G1: Strong OB POI Retest (15m/1h/4h)",
        poi_kind="smc_poi_stack",
        symbol="GBPUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.80,
        swing_left=2,
        primary_rr=1.6,
        max_chase_atr=1.75,
        max_penetration_atr=1.00,
        min_wick_body_ratio=1.20,
        eqh_tolerance_atr=0.12,
        align_setup_bias=False,
        ob_only=True,
        composite_poi=False,
        enable_fvg_inducement_shield=True,
        weekend_require_mss=False,
        trigger_invalidation=True,
        london_ny_only=False,
        db_path="data/gbp_g1_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="G2",
        name="GBP G2: Liquidity Breakout (15m/1h/2h · Âu–Mỹ)",
        poi_kind="liq_breakout",
        symbol="GBPUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="2h",
        displacement_mult=0.55,
        min_body_ratio=0.55,
        buffer_atr_mult=0.60,
        swing_left=2,
        primary_rr=1.40,
        min_penetration_atr=0.08,
        max_chase_atr=0.85,
        eqh_tolerance_atr=0.12,
        min_pool_score=2.85,
        exclude_htf_swing=True,
        london_ny_only=True,
        align_setup_bias=True,
        buffer_cap_atr=1.0,
        sl_min_dist=0.0015,
        sl_max_dist=0.0036,
        max_sl_atr=3.2,
        max_sl_chase_atr=4.0,
        tp_floor=0.0020,
        tp_ceiling=0.0068,
        htf_bias_tf="4h",
        db_path="data/gbp_g2_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="G4",
        name="GBP G4: Breaker OB Retest (15m/1h/4h · Âu–Mỹ)",
        poi_kind="breaker_ob",
        symbol="GBPUSDc",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.70,
        swing_left=2,
        primary_rr=1.50,
        max_chase_atr=1.8,
        london_ny_only=True,
        align_setup_bias=True,
        buffer_cap_atr=1.0,
        sl_min_dist=0.0014,
        sl_max_dist=0.0036,
        max_sl_atr=3.2,
        max_sl_chase_atr=4.0,
        tp_floor=0.0020,
        tp_ceiling=0.0068,
        db_path="data/gbp_g4_paper_trading.sqlite3",
        live_mode=False,
    ),
)

DEFAULT_JPY_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    ExperimentalFlowConfig(
        flow_id="J1",
        name="JPY J1: Range Mean-Reversion (30m/1h/4h · 24h)",
        poi_kind="range_mean_reversion",
        symbol="USDJPYc",
        trigger_tf="30min",
        setup_tf="1h",
        macro_tf="4h",
        displacement_mult=0.50,
        buffer_atr_mult=0.75,
        swing_left=3,
        primary_rr=1.40,
        max_chase_atr=3.5,
        max_mss_body_atr=1.65,
        zone_ttl_bars=48,
        retest_window_bars=12,
        min_penetration_atr=0.04,
        max_penetration_atr=0.85,
        min_wick_body_ratio=1.25,
        min_body_ratio=0.55,
        retest_tol_atr=0.25,
        eqh_tolerance_atr=0.12,
        allow_counter_setup=True,
        min_pool_score=0.0,
        exclude_htf_swing=False,
        breakout_lookback=20,
        macro_swing_left=None,
        min_stretch_atr=0.0,
        max_macro_e21_overshoot_atr=None,
        max_macro_adx=25.0,
        max_setup_adx=32.0,
        bb_period=20,
        bb_std=2.0,
        min_setup_e21_stretch_atr=1.2,
        d1_trend_align_adx=18.0,
        rsi_period=14,
        div_lookback_bars=60,
        min_rsi_diff=2.0,
        rsi_extreme_low=38.0,
        rsi_extreme_high=62.0,
        min_rsi_mid_cool=6.0,
        london_ny_only=False,
        align_setup_bias=False,
        buffer_cap_atr=None,
        sl_min_dist=0.14,
        sl_max_dist=0.28,
        max_sl_atr=3.8,
        max_sl_chase_atr=5.3,
        tp_floor=0.20,
        tp_ceiling=0.45,
        db_path="data/jpy_j1_paper_trading.sqlite3",
        live_mode=False,
    ),
)

XAU_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_XAU_FLOWS)
BTC_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_BTC_FLOWS)
USTEC_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_USTEC_FLOWS)
USOIL_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_USOIL_FLOWS)
EUR_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_EUR_FLOWS)
GBP_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_GBP_FLOWS)
JPY_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_JPY_FLOWS)
DEFAULT_EXPERIMENTAL_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    *DEFAULT_XAU_FLOWS,
    *DEFAULT_BTC_FLOWS,
    *DEFAULT_USTEC_FLOWS,
    *DEFAULT_USOIL_FLOWS,
    *DEFAULT_EUR_FLOWS,
    *DEFAULT_GBP_FLOWS,
    *DEFAULT_JPY_FLOWS,
)


def in_session_window(
    hour_utc: int,
    *,
    london_ny_only: bool,
    asia_weekend_only: bool = False,
    weekday_utc: int | None = None,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
) -> bool:
    hr = int(hour_utc) % 24
    if asia_weekend_only:
        is_wknd = weekday_utc is not None and int(weekday_utc) >= 5
        return is_wknd or hr >= 22 or hr < 7
    if session_start_utc is not None and session_end_utc is not None:
        st = int(session_start_utc) % 24
        en = int(session_end_utc) % 24
        if st == en:
            return True
        if st < en:
            return st <= hr < en
        return hr >= st or hr < en
    if london_ny_only:
        return LONDON_NY_SESSION_START_HOUR_UTC <= hr < LONDON_NY_SESSION_END_HOUR_UTC
    return True


def session_window_label(
    *,
    london_ny_only: bool,
    asia_weekend_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
) -> str:
    if asia_weekend_only:
        return "Phiên Á (22:00–07:00 UTC) & Cuối tuần"
    if session_start_utc is not None and session_end_utc is not None:
        st = int(session_start_utc) % 24
        en = int(session_end_utc) % 24
        st_vn = (st + 7) % 24
        en_vn = (en + 7) % 24
        return f"{st:02d}:00–{en:02d}:00 UTC ({st_vn:02d}:00–{en_vn:02d}:00 VN)"
    if london_ny_only:
        return f"Âu–Mỹ ({LONDON_NY_SESSION_START_HOUR_UTC:02d}:00–{LONDON_NY_SESSION_END_HOUR_UTC:02d}:00 UTC) (13:00–03:00 VN)"
    return "24/24"


class ExperimentalFlowRunner:
    def __init__(
        self,
        config: ExperimentalFlowConfig,
        market_data: MT5MarketDataService,
        settings: Settings,
        live_executor: Any | None = None,
        journal_path: Path | str | None = None,
        boss_flow: Any | None = None,
        shared_paper_registry: dict[str, tuple[PaperStore, PaperTradingService]] | None = None,
    ) -> None:
        self.config = config
        self.market_data = market_data
        self.settings = settings
        self.live_executor = live_executor
        self.boss_flow = boss_flow
        prod_data_dir = (ROOT_DIR / "data").resolve()
        db_file = Path(config.db_path)
        if not db_file.is_absolute():
            db_file = ROOT_DIR / db_file
        if isinstance(market_data, PaperStore) and getattr(market_data, "db_path", None):
            md_db = Path(str(market_data.db_path))
            if str(market_data.db_path) != ":memory:":
                md_db_res = md_db if md_db.is_absolute() else (ROOT_DIR / md_db)
                if md_db_res.resolve().parent != prod_data_dir and db_file.resolve().parent == prod_data_dir:
                    db_file = md_db_res
        resolved_db_file = db_file.resolve()
        if journal_path is not None:
            self.journal_path: Path | str | None = journal_path
        elif resolved_db_file.parent != prod_data_dir:
            self.journal_path = resolved_db_file.parent / "tuning" / "live_journal.jsonl"
        else:
            non_prod_parent: Path | None = None
            for cand_raw in (
                getattr(market_data, "db_path", None),
                getattr(settings, "paper_db_path", None) if isinstance(getattr(settings, "paper_db_path", None), (str, Path)) else None,
            ):
                if not cand_raw or str(cand_raw) == ":memory:":
                    continue
                cp = Path(str(cand_raw))
                if not cp.is_absolute():
                    cp = ROOT_DIR / cp
                if cp.resolve().parent != prod_data_dir:
                    non_prod_parent = cp.resolve().parent
                    break
            self.journal_path = (non_prod_parent / "tuning" / "live_journal.jsonl") if non_prod_parent is not None else None
        norm_db_key = str(resolved_db_file)
        lev = int(getattr(settings, "paper_leverage", 500) or 500)
        init_bal_usd = _normalize_flow_initial_balance_usd(config.initial_balance)
        if shared_paper_registry is not None and norm_db_key in shared_paper_registry:
            self.store, self.service = shared_paper_registry[norm_db_key]
        else:
            self.store = PaperStore(db_file)
            self.store.initialize(
                initial_balance=Decimal(str(init_bal_usd)),
                leverage=lev,
            )
            self.service = PaperTradingService(
                self.store,
                market_data,
                isolated_paper_label=config.flow_id,
            )
            if shared_paper_registry is not None:
                shared_paper_registry[norm_db_key] = (self.store, self.service)
        try:
            self.service._owner_runner = self
        except Exception:
            pass
        self._last_trigger_at: pd.Timestamp | None = None
        self._last_evaluated_bar_ts: pd.Timestamp | None = None
        self._structural_migrated_at_utc: pd.Timestamp | None = None
        self._bias: Bias | None = None
        self._setup_bias: Bias | None = None
        self._trigger_bias: Bias | None = None
        self._latest_status: str = "Đang chờ nến đóng..."
        self._last_error: str | None = None
        self._last_processed_tick_sig: tuple[int, Any, Any] | None = None
        self._latest_closed_frames: dict[str, pd.DataFrame] = {}
        self._latest_market_context: MarketContextSnapshot | None = None
        self._pending_quote_retry_deadline_mono: float = 0.0
        self._pending_quote_retry_prev_ts: pd.Timestamp | None = None
        self._pending_quote_retry_bar_ts: pd.Timestamp | None = None
        self._pending_quote_retry_last_quote_msc: int = 0
        self._ict_2022_seen_zones: set[tuple[str, pd.Timestamp]] = set()
        self._silver_bullet_seen_zones: set[tuple[str, pd.Timestamp]] = set()
        self._silver_bullet_used_windows: set[tuple[int, str]] = set()
        self._ote_seen_zones: set[tuple[str, pd.Timestamp]] = set()
        if self.config.poi_kind == "silver_bullet":
            self._hydrate_silver_bullet_used_windows()

    @property
    def _paper_service(self) -> PaperTradingService:
        return self.service

    def _flow_matching_origins(self, origin_tag: str | None = None) -> set[str]:
        fid_up = self.config.flow_id.strip().upper()
        fid_low = fid_up.lower()
        base = {
            f"auto_{fid_low}",
            f"paper_{fid_low}",
            f"paper_{fid_low}_{self.config.symbol.strip().lower()}",
        }
        if origin_tag:
            base.add(origin_tag.strip().lower())
        try:
            if core_slot_flow_id(self.config.symbol, 1).upper() == fid_up:
                base.update(s.lower() for s in core_slot_matching_origins(self.config.symbol, 1))
            elif core_slot_flow_id(self.config.symbol, 2).upper() == fid_up:
                base.update(s.lower() for s in core_slot_matching_origins(self.config.symbol, 2))
        except Exception:
            pass
        return base

    def _hydrate_silver_bullet_used_windows(self) -> None:
        cutoff_msc = max(0, int(time.time() * 1000) - 36 * 3_600_000)
        sym_cf = self.config.symbol.strip().casefold()
        allowed_origins = self._flow_matching_origins()
        opened_msc_list: list[int] = []
        seen_store_keys: set[str] = set()
        for st_obj, is_live_st in (
            (self.store, False),
            (getattr(self.live_executor, "store", None) if self.live_executor is not None else None, True),
        ):
            if st_obj is None:
                continue
            raw_p = getattr(st_obj, "db_path", None)
            st_key = str(Path(raw_p).resolve()) if raw_p is not None and str(raw_p) != ":memory:" else f"id:{id(st_obj)}"
            if st_key in seen_store_keys:
                continue
            seen_store_keys.add(st_key)
            try:
                open_list = st_obj.get_open_positions() if hasattr(st_obj, "get_open_positions") else []
                for op in open_list:
                    if op.symbol.strip().casefold() != sym_cf or int(op.opened_at_msc) < cutoff_msc:
                        continue
                    if is_live_st and hasattr(st_obj, "get_position_origin"):
                        orig = str(st_obj.get_position_origin(op.position_id) or "").strip().lower()
                        if orig not in allowed_origins:
                            continue
                    opened_msc_list.append(int(op.opened_at_msc))
                hist_list = (
                    st_obj.get_history_closed_since(cutoff_msc)
                    if hasattr(st_obj, "get_history_closed_since")
                    else (st_obj.get_history(limit=50) if hasattr(st_obj, "get_history") else [])
                )
                for tr in hist_list:
                    if tr.position.symbol.strip().casefold() != sym_cf:
                        continue
                    op_msc = int(getattr(tr.position, "opened_at_msc", 0) or 0)
                    if op_msc < cutoff_msc:
                        continue
                    if is_live_st and hasattr(st_obj, "get_position_origin"):
                        orig = str(st_obj.get_position_origin(tr.position.position_id) or "").strip().lower()
                        if orig not in allowed_origins:
                            continue
                    opened_msc_list.append(op_msc)
            except Exception:
                continue
        for op_msc in opened_msc_list:
            for probe_msc in (op_msc, max(0, op_msc - 1_000)):
                ts_utc = pd.to_datetime(probe_msc, unit="ms", utc=True)
                kz, day_id = check_silver_bullet_killzone(ts_utc)
                if kz is not None:
                    self._silver_bullet_used_windows.add((day_id, kz))
                    break

    def _clear_pending_quote_retry(self) -> None:
        self._pending_quote_retry_deadline_mono = 0.0
        self._pending_quote_retry_prev_ts = None
        self._pending_quote_retry_bar_ts = None
        self._pending_quote_retry_last_quote_msc = 0

    def has_pending_quote_retry(self) -> bool:
        return self._pending_quote_retry_deadline_mono > 0.0

    def _try_pending_quote_retry(self, quote: Quote) -> None:
        if self._pending_quote_retry_deadline_mono <= 0.0:
            return
        if not self.config.enabled:
            self._clear_pending_quote_retry()
            return
        if quote.symbol.strip().casefold() != self.config.symbol.strip().casefold():
            return
        if time.monotonic() > self._pending_quote_retry_deadline_mono:
            self._clear_pending_quote_retry()
            return
        bar_ts = self._pending_quote_retry_bar_ts
        if bar_ts is None or not self._latest_closed_frames:
            self._clear_pending_quote_retry()
            return
        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=9))
        bar_close_utc = pd.to_datetime(bar_ts, utc=True) + trig_delta
        quote_utc = pd.to_datetime(quote.time_msc, unit="ms", utc=True)
        if abs((quote_utc - bar_close_utc).total_seconds()) > 45.0:
            self._clear_pending_quote_retry()
            return
        q_msc = int(quote.time_msc)
        if q_msc <= self._pending_quote_retry_last_quote_msc:
            return
        age_fn = getattr(self.market_data, "get_quote_age_seconds", None)
        if callable(age_fn):
            age = age_fn(self.config.symbol)
            if age is None:
                return
            if isinstance(age, (int, float)) and age > float(MAX_QUOTE_AGE_SECONDS):
                return
        saved_deadline = self._pending_quote_retry_deadline_mono
        saved_prev_ts = self._pending_quote_retry_prev_ts
        self._clear_pending_quote_retry()
        self._last_trigger_at = saved_prev_ts
        if self._last_evaluated_bar_ts == bar_ts:
            self._last_evaluated_bar_ts = saved_prev_ts
        self.on_quote(quote, self._latest_closed_frames, _retry_deadline_mono=saved_deadline)

    async def recover(self) -> None:
        if not self.config.enabled:
            self.service.recovery_complete = True
            return
        if self.config.live_mode and not self.store.get_open_positions():
            self.service.recovery_complete = True
            return
        try:
            await self.service.recover()
        except Exception as exc:
            logger.warning("[%s] Không thể recover Paper service: %s", self.config.flow_id, exc)
            self.service.recovery_complete = not bool(self.store.get_open_positions())

    def required_timeframes(self) -> set[str]:
        if not self.config.enabled:
            return set()
        tfs = {self.config.trigger_tf, self.config.setup_tf, self.config.macro_tf}
        if (
            (self.config.min_opposing_htf_ob_room_r is not None and self.config.min_opposing_htf_ob_room_r > 0)
            or self.config.tp_mode != "legacy_rr"
        ):
            tfs |= {"1h", "4h"}
        if self.config.htf_bias_tf and self.config.poi_kind in ("liq_breakout", "sfp_sweep", "key_liquidity_sfp"):
            tfs.add(self.config.htf_bias_tf)
        if self.config.poi_kind == "range_mean_reversion" and self.config.d1_trend_align_adx is not None:
            tfs.add("1d")
        return tfs

    def process_tick(self, quote: Quote, *, seen_service_ids: set[int] | None = None) -> None:
        if not self.config.enabled:
            return
        if quote.symbol.strip().casefold() != self.config.symbol.strip().casefold():
            return
        if not self.config.live_mode:
            svc_id = id(self.service)
            already_seen_svc = seen_service_ids is not None and svc_id in seen_service_ids
            if seen_service_ids is not None:
                seen_service_ids.add(svc_id)
            tick_sig = (int(quote.time_msc), quote.bid, quote.ask)
            svc_sig = (quote.symbol.strip().casefold(), int(quote.time_msc), quote.bid, quote.ask)
            if (
                not already_seen_svc
                and self._last_processed_tick_sig != tick_sig
                and getattr(self.service, "_last_dedup_tick_sig", None) != svc_sig
            ):
                self._last_processed_tick_sig = tick_sig
                try:
                    self.service._last_dedup_tick_sig = svc_sig
                except Exception:
                    pass
                try:
                    self.service.process_tick(quote)
                except Exception as exc:
                    logger.debug("[%s] process_tick paper_service error: %s", self.config.flow_id, exc)
            else:
                self._last_processed_tick_sig = tick_sig
        if self._pending_quote_retry_deadline_mono > 0.0:
            self._try_pending_quote_retry(quote)

    def _live_ready_pair(self, shared_account: dict[str, Any] | None = None) -> tuple[bool, str | None]:
        if self.live_executor is None:
            return False, None
        acct = shared_account if shared_account is not None else resolve_live_account(self.live_executor)
        if acct.get("ok"):
            return True, None
        return False, f"Không đọc được tài khoản MT5: {acct.get('error')}"

    def _in_allowed_session(self, hour_utc: int, *, weekday_utc: int | None = None) -> bool:
        return in_session_window(
            hour_utc,
            london_ny_only=self.config.london_ny_only,
            asia_weekend_only=self.config.asia_weekend_only,
            weekday_utc=weekday_utc,
            session_start_utc=self.config.session_start_utc,
            session_end_utc=self.config.session_end_utc,
        )

    def _allowed_session_text(self) -> str:
        return session_window_label(
            london_ny_only=self.config.london_ny_only,
            asia_weekend_only=self.config.asia_weekend_only,
            session_start_utc=self.config.session_start_utc,
            session_end_utc=self.config.session_end_utc,
        )

    def has_open_position_for_mode(self, live_mode: bool) -> bool:
        sym_cf = self.config.symbol.strip().casefold()
        if not live_mode:
            return any(
                p.symbol.strip().casefold() == sym_cf
                for p in self.store.get_open_positions()
            )
        if self.live_executor is None:
            return False
        origin_tag = f"auto_{self.config.flow_id.lower()}"
        live_store = getattr(self.live_executor, "store", None)
        if live_store is not None:
            for p in live_store.get_open_positions():
                if p.symbol.strip().casefold() != sym_cf:
                    continue
                try:
                    if live_store.get_position_origin(p.position_id) == origin_tag:
                        return True
                except Exception:
                    continue
        open_fn = getattr(self.live_executor, "open_positions", None)
        if callable(open_fn):
            try:
                for row in open_fn():
                    if str(row.get("symbol", "")).strip().casefold() != sym_cf:
                        continue
                    row_orig = row.get("origin")
                    if row_orig is None and live_store is not None and row.get("position_id"):
                        try:
                            row_orig = live_store.get_position_origin(str(row["position_id"]))
                        except Exception:
                            row_orig = None
                    if row_orig == origin_tag:
                        return True
            except Exception:
                pass
        return False

    def _execution_mode_tag(self, use_live: bool) -> str:
        return f"live_{self.config.flow_id.lower()}" if use_live else f"paper_{self.config.flow_id.lower()}"

    def _journal(self, event: str, payload: dict[str, Any]) -> None:
        try:
            tuning_journal.append_event(event, payload, self.journal_path)
        except Exception:
            pass

    @staticmethod
    def _classify_order_error_gate(reason: str) -> str:
        text = (reason or "").casefold()
        if "execution blocked" in text or "mt5" in text:
            return "execution_blocked"
        if "daily" in text or "session loss" in text or "-3" in text:
            return "daily_loss"
        if "fresh" in text or "quote" in text or "đã cũ" in text:
            return "quote_freshness"
        if "risk" in text or "margin" in text or "volume" in text or "position" in text:
            return "risk_budget"
        return "order_rejected"

    def warm_up(self, symbol: str, closed_frames: dict[str, pd.DataFrame]) -> None:
        if symbol.strip().casefold() != self.config.symbol.strip().casefold():
            return
        self._clear_pending_quote_retry()
        if not self.config.enabled:
            self._latest_status = "⏸️ Đang tắt"
            return
        self._latest_closed_frames = closed_frames
        trig_df = closed_frames.get(self.config.trigger_tf, pd.DataFrame())
        setup_df = closed_frames.get(self.config.setup_tf, pd.DataFrame())
        macro_df = closed_frames.get(self.config.macro_tf, pd.DataFrame())
        if trig_df.empty or setup_df.empty or macro_df.empty or len(trig_df) < 20:
            self._latest_status = f"⏳ Chờ đủ dữ liệu ({self.config.trigger_tf}/{self.config.setup_tf}/{self.config.macro_tf})"
            return
        latest_ts = pd.Timestamp(trig_df.iloc[-1]["datetime"])
        self._last_trigger_at = latest_ts
        self._evaluate_closed_bar(None, trig_df, setup_df, macro_df, latest_ts, allow_open=False)

    def on_quote(
        self,
        quote: Quote,
        closed_frames: dict[str, pd.DataFrame],
        *,
        _retry_deadline_mono: float | None = None,
    ) -> None:
        if quote.symbol.strip().casefold() != self.config.symbol.strip().casefold():
            return
        self.process_tick(quote)

        if not self.config.enabled:
            self._clear_pending_quote_retry()
            self._latest_status = "⏸️ Đang tắt"
            return

        self._latest_closed_frames = closed_frames
        trig_df = closed_frames.get(self.config.trigger_tf, pd.DataFrame())
        setup_df = closed_frames.get(self.config.setup_tf, pd.DataFrame())
        macro_df = closed_frames.get(self.config.macro_tf, pd.DataFrame())
        if trig_df.empty or setup_df.empty or macro_df.empty or len(trig_df) < 20:
            self._latest_status = f"⏳ Chờ đủ dữ liệu ({self.config.trigger_tf}/{self.config.setup_tf}/{self.config.macro_tf})"
            return

        latest_ts = pd.Timestamp(trig_df.iloc[-1]["datetime"])
        prev_ts = self._last_trigger_at
        if prev_ts is not None and latest_ts <= prev_ts:
            return
        self._last_trigger_at = latest_ts

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=9))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        quote_utc = pd.to_datetime(quote.time_msc, unit="ms", utc=True)
        mig_utc = getattr(self, "_structural_migrated_at_utc", None)
        post_migration_ok = mig_utc is None or bar_close_utc > mig_utc
        is_fresh_bar_close = post_migration_ok and abs((quote_utc - bar_close_utc).total_seconds()) <= 45.0
        self._evaluate_closed_bar(
            quote, trig_df, setup_df, macro_df, latest_ts, allow_open=is_fresh_bar_close
        )
        if (
            is_fresh_bar_close
            and self._last_error
            and self._classify_order_error_gate(self._last_error) == "quote_freshness"
        ):
            deadline = (
                _retry_deadline_mono
                if _retry_deadline_mono is not None
                else (time.monotonic() + float(QUOTE_FRESHNESS_RETRY_SECONDS))
            )
            if time.monotonic() <= deadline:
                self._pending_quote_retry_deadline_mono = deadline
                self._pending_quote_retry_prev_ts = prev_ts
                self._pending_quote_retry_bar_ts = latest_ts
                self._pending_quote_retry_last_quote_msc = int(quote.time_msc)
            else:
                self._clear_pending_quote_retry()
        else:
            self._clear_pending_quote_retry()

    def _notify_boss_entry(
        self,
        *,
        pos: Any,
        quote: Quote,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        zone: SMCZone,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        if self.boss_flow is None:
            return
        try:
            from .boss_flow import build_signal_review_payload

            macro_df = self._latest_closed_frames.get(self.config.macro_tf)
            sig_id = f"{self.config.flow_id}:{pos.position_id}"
            aux_fn = getattr(self.boss_flow, "resolve_runtime_aux_context", None)
            aux_kwargs: dict[str, Any] = {}
            if callable(aux_fn):
                try:
                    loaded_aux = aux_fn(
                        self.config.symbol,
                        ltf_tf=self.config.trigger_tf,
                        mtf_tf=self.config.setup_tf,
                        as_of=int(quote.time_msc),
                    )
                    if isinstance(loaded_aux, dict):
                        aux_kwargs = loaded_aux
                except Exception as aux_exc:
                    logger.warning(
                        "⚠️ [%s] Lỗi nạp ngữ cảnh phụ trợ cho Boss (tiếp tục gửi payload cơ bản): %s",
                        self.config.flow_id,
                        aux_exc,
                    )
            cur_micro = aux_kwargs.get("micro_df")
            has_micro = isinstance(cur_micro, pd.DataFrame) and not cur_micro.empty
            if not has_micro and aux_kwargs.get("micro_tf"):
                own_micro = self._latest_closed_frames.get(str(aux_kwargs["micro_tf"]))
                if isinstance(own_micro, pd.DataFrame) and not own_micro.empty:
                    aux_kwargs["micro_df"] = own_micro
            payload = build_signal_review_payload(
                signal_id=sig_id,
                mode="live" if use_live else "paper",
                as_of=int(quote.time_msc),
                symbol=self.config.symbol,
                bid=float(quote.bid),
                ask=float(quote.ask),
                htf_tf=self.config.macro_tf,
                mtf_tf=self.config.setup_tf,
                ltf_tf=self.config.trigger_tf,
                htf_df=macro_df,
                mtf_df=setup_df,
                ltf_df=trig_df,
                min_net_rr=1.5,
                **aux_kwargs,
            )
            self.boss_flow.enqueue_entry(
                {
                    "flow_id": self.config.flow_id,
                    "origin_flow_id": self.config.flow_id,
                    "origin": origin_tag,
                    "position_id": str(pos.position_id),
                    "allow_late_refresh": True,
                    "raw_timeframes": {
                        "htf": self.config.macro_tf,
                        "mtf": self.config.setup_tf,
                        "ltf": self.config.trigger_tf,
                    },
                    "payload": payload,
                }
            )
        except Exception as exc:
            logger.warning("⚠️ [%s] Lỗi gửi tín hiệu tới Boss: %s", self.config.flow_id, exc)
            rec_err = getattr(self.boss_flow, "record_notify_error", None)
            if callable(rec_err):
                try:
                    rec_err(self.config.flow_id, str(exc))
                except Exception:
                    pass

    def _compute_sl_tp(
        self,
        side: Bias,
        entry: Decimal,
        zone: SMCZone,
        trig_df: pd.DataFrame,
    ) -> tuple[Decimal, Decimal] | None:
        if trig_df is None or len(trig_df) < 14 or not entry.is_finite() or entry <= Decimal("0"):
            return None
        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return None
        atr_dec = Decimal(str(round(cur_atr, 6)))
        buffer = atr_dec * Decimal(str(self.config.buffer_atr_mult))
        eff_buf_cap = (
            self.config.buffer_cap_atr
            if self.config.buffer_cap_atr is not None
            else EFFECTIVE_BUFFER_CAP_ATR
        )
        local_buffer = min(buffer, atr_dec * Decimal(str(eff_buf_cap)))
        retest_win = min(len(trig_df), max(6, self.config.swing_left * 3))
        recent = trig_df.tail(retest_win)
        is_sfp = str(getattr(zone, "kind", "")).lower() == "sfp_sweep"
        z_lo_f = float(zone.lower)
        z_hi_f = float(zone.upper)
        if not (math.isfinite(z_lo_f) and math.isfinite(z_hi_f)):
            return None
        zone_w = z_hi_f - z_lo_f
        if not is_sfp and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * cur_atr:
            zone_anchor = Decimal(str(round(0.5 * (z_lo_f + z_hi_f), 6)))
        else:
            zone_anchor = Decimal(str(z_lo_f if side == "buy" else z_hi_f))
        zone_prot = zone_anchor - local_buffer if side == "buy" else zone_anchor + local_buffer

        if side == "buy":
            ext_f = float(recent["low"].min())
            if not math.isfinite(ext_f):
                return None
            struct_ext = Decimal(str(ext_f))
            stop = struct_ext - local_buffer if is_sfp else min(struct_ext - local_buffer, zone_prot)
            raw_dist_f = float(entry - stop)
        else:
            ext_f = float(recent["high"].max())
            if not math.isfinite(ext_f):
                return None
            struct_ext = Decimal(str(ext_f))
            stop = struct_ext + local_buffer if is_sfp else max(struct_ext + local_buffer, zone_prot)
            raw_dist_f = float(stop - entry)
        if not math.isfinite(raw_dist_f):
            return None

        chase_sl_cap = (
            float(self.config.max_sl_chase_atr)
            if self.config.max_sl_chase_atr is not None
            else (MAX_SL_CHASE_ATR_L2 if is_sfp else MAX_SL_CHASE_ATR_L1)
        )
        if raw_dist_f > chase_sl_cap * cur_atr:
            self._latest_status = f"🛡️ Bỏ qua do SL cấu trúc quá rộng ({raw_dist_f / cur_atr:.2f}x ATR > {chase_sl_cap:.2f}x ATR)"
            return None

        tf_mins = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
        max_tf_scale_f = round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)
        tp_tf_scale_f = round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)
        eff_max_sl_atr = (
            self.config.max_sl_atr
            if self.config.max_sl_atr is not None
            else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
        )
        atr_sl_cap = atr_dec * Decimal(str(eff_max_sl_atr))
        rprof = get_risk_profile(self.config.symbol)
        reg_atr15 = liquidity_context.get_symbol_regime_atr_15m(
            self.config.symbol,
            current_price=float(entry),
        )
        dyn_b = resolve_dynamic_sl_tp_bounds(
            self.config.symbol,
            sl_min_override=self.config.sl_min_dist,
            sl_max_override=self.config.sl_max_dist,
            tp_floor_override=self.config.tp_floor,
            tp_ceiling_override=self.config.tp_ceiling,
            max_tf_scale=max_tf_scale_f,
            tp_tf_scale=tp_tf_scale_f,
            regime_atr_15m=reg_atr15,
            current_price=float(entry),
        )
        if dyn_b["sl_min_override"] is not None:
            min_dist = max(
                Decimal(str(round(dyn_b["sl_min_override"], 6))),
                atr_dec * Decimal(str(rprof.atr_floor_mult)),
            )
        else:
            min_dist = max(
                Decimal(str(round(dyn_b["abs_min_dist"], 6))),
                min(Decimal(str(round(dyn_b["min_dist"], 6))), atr_dec * Decimal(str(rprof.atr_floor_mult))),
            )
        max_dist = Decimal(str(round(dyn_b["sl_max_dist"], 6)))
        try:
            hr = int(pd.to_datetime(trig_df.iloc[-1]["datetime"], utc=True).hour)
            if US_SESSION_HOURS_UTC[0] <= hr <= US_SESSION_HOURS_UTC[1]:
                max_dist *= US_SESSION_MAX_SL_MULT
                min_dist = max(min_dist, min(max_dist * Decimal("0.35"), atr_dec * Decimal("0.95")))
        except Exception:
            pass
        max_dist = max(min_dist, min(max_dist, atr_sl_cap))

        if side == "buy":
            if stop >= entry:
                stop = entry - min_dist
            dist = entry - stop
            if dist < min_dist:
                stop = entry - min_dist
            elif dist > max_dist:
                stop = entry - max_dist
        else:
            if stop <= entry:
                stop = entry + min_dist
            dist = stop - entry
            if dist < min_dist:
                stop = entry + min_dist
            elif dist > max_dist:
                stop = entry + max_dist

        raw_spec = CENT_SYMBOL_SPECS.get(self.config.symbol)
        if raw_spec is None:
            sym_u = self.config.symbol.strip().upper()
            raw_spec = next((v for k, v in CENT_SYMBOL_SPECS.items() if k.upper() == sym_u), None)
        tick_sz = Decimal(str(raw_spec["trade_tick_size"])) if raw_spec is not None else Decimal("0")
        if tick_sz > 0:
            stop = ((stop / tick_sz).quantize(Decimal("1")) * tick_sz).quantize(tick_sz)

        risk = abs(entry - stop)
        if risk <= 0:
            return None
        reward = risk * Decimal(str(self.config.primary_rr))
        tp_floor = Decimal(str(round(dyn_b["tp_floor"], 6)))
        tp_ceiling = Decimal(str(round(dyn_b["tp_ceiling"], 6)))
        reward = max(tp_floor, min(tp_ceiling, reward))
        target = entry + reward if side == "buy" else entry - reward
        if tick_sz > 0:
            target = ((target / tick_sz).quantize(Decimal("1")) * tick_sz).quantize(tick_sz)
        if stop <= Decimal("0") or target <= Decimal("0"):
            return None
        return stop, target

    def _evaluate_closed_bar(
        self,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        latest_ts: pd.Timestamp,
        *,
        allow_open: bool = True,
    ) -> None:
        self._last_error = None
        if self.config.live_mode:
            live_ok, live_err = self._live_ready_pair()
            if not live_ok:
                mode_info = compute_effective_mode(
                    enabled=True,
                    requested_live=True,
                    live_ready=False,
                    blocked_reason=live_err,
                )
                self._latest_status = f"⛔ BLOCKED: {mode_info['reason']}"
                return
        macro_left = int(self.config.macro_swing_left or self.config.swing_left)
        macro_bias = determine_structure_bias(macro_df.tail(80).reset_index(drop=True), left=macro_left)
        setup_bias = determine_structure_bias(setup_df.tail(80).reset_index(drop=True), left=self.config.swing_left)
        trigger_bias = determine_structure_bias(trig_df.tail(80).reset_index(drop=True), left=self.config.swing_left)
        self._bias = macro_bias
        self._setup_bias = setup_bias
        self._trigger_bias = trigger_bias
        self._latest_market_context = analyze_market_context(
            trig_df,
            setup_df,
            macro_df,
            trigger_tf=self.config.trigger_tf,
            setup_tf=self.config.setup_tf,
            macro_tf=self.config.macro_tf,
            swing_left=self.config.swing_left,
            macro_swing_left=self.config.macro_swing_left,
            precomputed_biases=(macro_bias, setup_bias, trigger_bias),
        )
        if self.config.poi_kind not in ("v_reversal_breakout", "swing_sweep_div", "range_mean_reversion") and macro_bias is None:
            self._latest_status = f"⏳ Chờ xu hướng {self.config.macro_tf}"
            return

        use_live = bool(self.config.live_mode and self.live_executor is not None)
        origin_tag = f"auto_{self.config.flow_id.lower()}"
        if self.has_open_position_for_mode(use_live):
            mode_tag = "LIVE MT5" if use_live else "Paper"
            self._latest_status = f"🟢 [{mode_tag}] Đang giữ 1 vị thế mở"
            return

        if (
            self.config.max_macro_e21_counter_atr is not None
            and self.config.poi_kind not in ("v_reversal_breakout", "swing_sweep_div", "range_mean_reversion")
            and macro_bias in ("buy", "sell")
            and len(macro_df) >= 21
        ):
            m_closes_cnt = macro_df["close"].astype(float)
            m_e21_cnt = float(m_closes_cnt.ewm(span=21, adjust=False).mean().iloc[-1])
            m_atr_cnt = float(atr(macro_df, period=14).iloc[-1])
            m_c_cnt = float(m_closes_cnt.iloc[-1])
            if math.isfinite(m_atr_cnt) and m_atr_cnt > 0:
                cnt_atr = (
                    ((m_c_cnt - m_e21_cnt) / m_atr_cnt)
                    if macro_bias == "sell"
                    else ((m_e21_cnt - m_c_cnt) / m_atr_cnt)
                )
                if cnt_atr > float(self.config.max_macro_e21_counter_atr):
                    self._latest_status = (
                        f"🛡️ Khiên EMA21 {self.config.macro_tf}: giá ngược EMA21 {cnt_atr:.2f}x ATR "
                        f"(>{self.config.max_macro_e21_counter_atr:.2f}x) — chặn {macro_bias.upper()} cản tàu"
                    )
                    return

        if self.config.poi_kind in ("sfp_sweep", "key_liquidity_sfp"):
            self._evaluate_sfp_sweep(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_df=macro_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "smc_poi_stack":
            self._evaluate_smc_poi_stack(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "ema_pullback":
            self._evaluate_ema_pullback(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "range_breakout":
            self._evaluate_range_breakout(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "range_mean_reversion":
            self._evaluate_range_mean_reversion(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_df=macro_df,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "v_reversal_breakout":
            self._evaluate_v_reversal_breakout(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_df=macro_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "swing_sweep_div":
            self._evaluate_swing_sweep_div(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_df=macro_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "liq_breakout":
            self._evaluate_liq_breakout(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_df=macro_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "liq_flip_retest":
            self._evaluate_liq_flip_retest(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_df=macro_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "ict_2022":
            self._evaluate_ict_2022(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.poi_kind == "silver_bullet":
            self._evaluate_silver_bullet(
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_bias=macro_bias,
                latest_ts=latest_ts,
                allow_open=allow_open,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return

        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=9))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()}"
            return

        zones = detect_poi_zones_by_kind(setup_df, macro_bias, self.config.poi_kind, left=self.config.swing_left)
        if not zones:
            self._latest_status = f"🔍 Chưa có {self.config.poi_kind} ({macro_bias.upper()}) trên {self.config.setup_tf}"
            return

        setup_delta = TIMEFRAMES.get(self.config.setup_tf, pd.Timedelta(minutes=45))
        zone_ttl = setup_delta * max(1, int(self.config.zone_ttl_bars))
        latest_ts_utc = pd.to_datetime(latest_ts, utc=True)
        valid_zones = [
            z for z in zones
            if (pd.to_datetime(z.effective_confirmed_at, utc=True) + setup_delta) <= latest_ts_utc
            and (latest_ts_utc - (pd.to_datetime(z.effective_confirmed_at, utc=True) + setup_delta)) <= zone_ttl
            and (
                self.config.poi_kind != "ote_confluence"
                or (z.side, pd.Timestamp(z.formed_at)) not in self._ote_seen_zones
            )
        ]
        if not valid_zones:
            self._latest_status = f"🔍 Chưa có {self.config.poi_kind} còn hạn"
            return

        setup_ts_arr = pd.to_datetime(setup_df["datetime"], utc=True)
        setup_cl_arr = setup_df["close"].to_numpy(float)
        trig_ts_arr = pd.to_datetime(trig_df["datetime"], utc=True)
        trig_cl_arr = trig_df["close"].to_numpy(float)

        def _is_zone_invalidated(cand_z: SMCZone) -> bool:
            z_ready = pd.to_datetime(cand_z.effective_confirmed_at, utc=True) + setup_delta
            s_mask = setup_ts_arr >= z_ready
            if s_mask.any():
                s_closes = setup_cl_arr[s_mask.to_numpy()]
                if (cand_z.side == "buy" and (s_closes < cand_z.lower).any()) or (
                    cand_z.side == "sell" and (s_closes > cand_z.upper).any()
                ):
                    return True
            t_mask = trig_ts_arr >= z_ready
            if t_mask.any():
                t_closes = trig_cl_arr[t_mask.to_numpy()]
                if (cand_z.side == "buy" and (t_closes < cand_z.lower).any()) or (
                    cand_z.side == "sell" and (t_closes > cand_z.upper).any()
                ):
                    return True
            return False

        alive_zones = [cz for cz in valid_zones if not _is_zone_invalidated(cz)]
        if not alive_zones:
            last_z = valid_zones[-1]
            self._latest_status = f"❌ Vùng {self.config.poi_kind} [{last_z.lower:.2f}-{last_z.upper:.2f}] đã bị phá"
            return

        z = alive_zones[-1]
        z_start = pd.to_datetime(z.effective_confirmed_at, utc=True) + setup_delta

        recent = trig_df.tail(max(1, int(self.config.retest_window_bars)))
        retested = False
        for _, row in recent.iterrows():
            ts_r = pd.to_datetime(row["datetime"], utc=True)
            if ts_r < z_start:
                continue
            lo_r, hi_r = float(row["low"]), float(row["high"])
            if lo_r <= z.upper and hi_r >= z.lower:
                retested = True
                break

        if not retested:
            self._latest_status = f"👀 Chờ retest {self.config.poi_kind} [{z.lower:.2f}-{z.upper:.2f}] ({macro_bias.upper()})"
            return

        if not has_mss_displacement(
            trig_df.tail(45).reset_index(drop=True),
            z.side,
            displacement_atr=self.config.displacement_mult,
            swing_window=self.config.swing_left,
        ):
            self._latest_status = f"⚡ Đang retest [{z.lower:.2f}-{z.upper:.2f}], chờ MSS {self.config.trigger_tf}"
            return

        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return
        last_close = float(trig_df.iloc[-1]["close"])
        last_open = float(trig_df.iloc[-1]["open"])
        chase = (last_close - z.upper) / cur_atr if z.side == "buy" else (z.lower - last_close) / cur_atr
        if chase > self.config.max_chase_atr or abs(last_close - last_open) / cur_atr > self.config.max_mss_body_atr:
            self._latest_status = f"🛡️ Chặn đuổi giá tại {self.config.poi_kind}"
            if allow_open and quote is not None:
                self._journal(
                    "blocked",
                    {
                        "symbol": self.config.symbol,
                        "flow": self.config.flow_id,
                        "mode": self._execution_mode_tag(use_live),
                        "gate": "chase_filter" if chase > self.config.max_chase_atr else "mss_exhaustion",
                        "reason": self._latest_status,
                        "side": z.side,
                        "bar_time": pd.Timestamp(latest_ts).isoformat(),
                    },
                )
            return

        if not allow_open or quote is None:
            self._latest_status = f"⚡ Tín hiệu trên nến cũ [{z.lower:.2f}-{z.upper:.2f}] — chờ nến đóng mới"
            return

        entered = self._execute_entry(
            side=z.side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )
        if entered and self.config.poi_kind == "ote_confluence":
            if len(self._ote_seen_zones) >= 512:
                self._ote_seen_zones.clear()
            self._ote_seen_zones.add((z.side, pd.Timestamp(z.formed_at)))

    def _evaluate_smc_poi_stack(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=5))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()}"
            return

        is_counter_local = bool(self._setup_bias is not None and self._setup_bias != macro_bias)
        setup_win = setup_df.tail(80).reset_index(drop=True)
        enriched_pois = [
            ep
            for ep in find_institutional_pois(
                setup_win,
                macro_bias,
                left=self.config.swing_left,
                strong_ob_only=True,
                composite_poi=bool(self.config.composite_poi),
                max_prior_touches=L1_MAX_PRIOR_TOUCHES,
                reject_deep_mitigated=L1_REJECT_DEEP_MITIGATED,
                is_counter_local=is_counter_local,
                discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
            )
            if (not self.config.ob_only or ep.zone.kind == "order_block")
            and (not self.config.enable_fvg_inducement_shield or ep.zone.kind != "fvg" or ep.has_ob_fvg_overlap)
        ]
        if not enriched_pois:
            lbl = "Order Block" if self.config.ob_only else "OB/FVG"
            self._latest_status = f"🔍 Chưa có {lbl} ({macro_bias.upper()}) trên {self.config.setup_tf}"
            return

        enriched_sorted = sorted(enriched_pois, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
        picked_eps = enriched_sorted[:L1_POI_STACK_SIZE]
        if len(enriched_sorted) > L1_POI_STACK_SIZE:
            extreme_ep = min(
                enriched_sorted,
                key=lambda ep: ep.zone.lower if macro_bias == "buy" else -ep.zone.upper,
            )
            if extreme_ep not in picked_eps:
                picked_eps[-1] = extreme_ep

        setup_delta = TIMEFRAMES.get(self.config.setup_tf, pd.Timedelta(hours=1))
        trig_atr_s = atr(trig_df, period=14)
        cur_atr = float(trig_atr_s.iloc[-1]) if len(trig_atr_s) > 0 else float("nan")
        tol_inv = L1_RETEST_BREATHING_ATR * cur_atr if (math.isfinite(cur_atr) and cur_atr > 0) else 0.0
        setup_ts_arr = pd.to_datetime(setup_df["datetime"], utc=True)
        setup_cl_arr = setup_df["close"].to_numpy(float)
        trig_ts_arr = pd.to_datetime(trig_df["datetime"], utc=True)
        trig_cl_arr = trig_df["close"].to_numpy(float)

        alive_zones: list[SMCZone] = []
        for ep in picked_eps:
            cz = ep.zone
            z_ready = pd.to_datetime(cz.effective_confirmed_at, utc=True) + setup_delta
            s_mask = setup_ts_arr >= z_ready
            broken = False
            if s_mask.any():
                s_closes = setup_cl_arr[s_mask.to_numpy()]
                if (cz.side == "buy" and (s_closes < cz.lower - tol_inv).any()) or (
                    cz.side == "sell" and (s_closes > cz.upper + tol_inv).any()
                ):
                    broken = True
            if not broken and self.config.trigger_invalidation:
                t_mask = trig_ts_arr >= z_ready
                if t_mask.any():
                    t_closes = trig_cl_arr[t_mask.to_numpy()]
                    if (cz.side == "buy" and (t_closes < cz.lower - tol_inv).any()) or (
                        cz.side == "sell" and (t_closes > cz.upper + tol_inv).any()
                    ):
                        broken = True
            if not broken:
                alive_zones.append(cz)

        if not alive_zones:
            self._latest_status = f"🔍 Các vùng POI {self.config.setup_tf} đã bị phá"
            return

        recent = trig_df.tail(max(1, int(self.config.retest_window_bars)))
        retested_zone: SMCZone | None = None
        for cz in alive_zones:
            z_ready = pd.to_datetime(cz.effective_confirmed_at, utc=True) + setup_delta
            for _, row in recent.iterrows():
                ts_r = pd.to_datetime(row["datetime"], utc=True)
                if ts_r < z_ready:
                    continue
                if float(row["low"]) <= cz.upper and float(row["high"]) >= cz.lower:
                    retested_zone = cz
                    break
            if retested_zone is not None:
                break

        if retested_zone is None:
            top_z = alive_zones[0]
            self._latest_status = f"👀 Chờ retest POI [{top_z.lower:.2f}-{top_z.upper:.2f}] ({macro_bias.upper()})"
            return

        has_mss = has_mss_displacement(
            trig_df.tail(45).reset_index(drop=True),
            retested_zone.side,
            displacement_atr=self.config.displacement_mult,
            swing_window=self.config.swing_left,
        )
        if not has_mss:
            self._latest_status = f"⚡ Đang retest [{retested_zone.lower:.2f}-{retested_zone.upper:.2f}], chờ MSS {self.config.trigger_tf}"
            return

        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return
        last_close = float(trig_df.iloc[-1]["close"])
        last_open = float(trig_df.iloc[-1]["open"])
        chase = (
            (last_close - retested_zone.upper) / cur_atr
            if retested_zone.side == "buy"
            else (retested_zone.lower - last_close) / cur_atr
        )
        if chase > self.config.max_chase_atr or abs(last_close - last_open) / cur_atr > self.config.max_mss_body_atr:
            self._latest_status = f"🛡️ Chặn đuổi giá tại {retested_zone.kind}"
            return

        if not allow_open or quote is None:
            self._latest_status = f"⚡ Tín hiệu trên nến cũ [{retested_zone.lower:.2f}-{retested_zone.upper:.2f}] — chờ nến đóng mới"
            return

        preview_entry = self._snap_target_price(entry_price(retested_zone.side, quote))
        sl_tp_preview = self._compute_sl_tp(retested_zone.side, preview_entry, retested_zone, trig_df)
        if sl_tp_preview is None:
            return
        planned_sl, _ = sl_tp_preview
        intact_obs = find_order_blocks(setup_win, retested_zone.side, left=self.config.swing_left) if not setup_win.empty else None
        trap_code, trap_reason = check_smart_antitrap_shield(
            self.config.symbol,
            retested_zone.side,
            "L1",
            trig_df,
            confirm_time=bar_close_utc,
            has_mss=has_mss,
            active_zone=retested_zone,
            setup_frame=setup_df,
            planned_stop=float(planned_sl),
            swing_left=self.config.swing_left,
            intact_obs=intact_obs,
            enable_fvg_inducement_shield=bool(self.config.enable_fvg_inducement_shield),
            weekend_require_mss=bool(self.config.weekend_require_mss),
        )
        if trap_code and trap_reason:
            self._latest_status = f"🛡️ Anti-Trap: {trap_reason}"
            self._journal(
                "blocked",
                {
                    "symbol": self.config.symbol,
                    "flow": self.config.flow_id,
                    "mode": self._execution_mode_tag(use_live),
                    "gate": "antitrap_shield",
                    "trap_code": trap_code,
                    "reason": trap_reason,
                    "side": retested_zone.side,
                    "bar_time": pd.Timestamp(latest_ts).isoformat(),
                    "entry": str(preview_entry),
                    "stop": str(planned_sl),
                    "sl_dist": round(float(abs(preview_entry - planned_sl)), 5),
                    "zone_low": round(float(retested_zone.lower), 5),
                    "zone_high": round(float(retested_zone.upper), 5),
                },
            )
            return

        self._execute_entry(
            side=retested_zone.side,
            zone=retested_zone,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_ict_2022(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return
        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=5))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()}"
            return
        zones = find_ict_2022_zones(
            trig_df,
            setup_df,
            macro_bias,
            swing_left=self.config.swing_left,
        )
        if not zones:
            self._latest_status = f"🔍 Chưa có sweep+FVG 2022 ICT ({macro_bias.upper()})"
            return
        z = zones[-1]
        z_key = (z.side, pd.Timestamp(z.formed_at))
        if z_key in self._ict_2022_seen_zones:
            self._latest_status = f"🔍 Vùng 2022 ICT [{z.lower:.2f}-{z.upper:.2f}] đã giao dịch"
            return
        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return
        last_close = float(trig_df.iloc[-1]["close"])
        last_open = float(trig_df.iloc[-1]["open"])
        chase = (last_close - z.upper) / cur_atr if z.side == "buy" else (z.lower - last_close) / cur_atr
        if chase > self.config.max_chase_atr or abs(last_close - last_open) / cur_atr > self.config.max_mss_body_atr:
            self._latest_status = f"🛡️ Chặn đuổi giá tại {self.config.poi_kind}"
            if allow_open and quote is not None:
                self._journal(
                    "blocked",
                    {
                        "symbol": self.config.symbol,
                        "flow": self.config.flow_id,
                        "mode": self._execution_mode_tag(use_live),
                        "gate": "chase_filter" if chase > self.config.max_chase_atr else "mss_exhaustion",
                        "reason": self._latest_status,
                        "side": z.side,
                        "bar_time": pd.Timestamp(latest_ts).isoformat(),
                    },
                )
            return
        if not allow_open or quote is None:
            self._latest_status = f"⚡ Tín hiệu 2022 ICT [{z.lower:.2f}-{z.upper:.2f}] — chờ nến đóng mới"
            return
        entered = self._execute_entry(
            side=z.side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )
        if entered:
            if len(self._ict_2022_seen_zones) >= 512:
                self._ict_2022_seen_zones.clear()
            self._ict_2022_seen_zones.add(z_key)

    def _evaluate_silver_bullet(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return
        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=5))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()}"
            return
        zones, kz, day_id = find_silver_bullet_zones(
            trig_df,
            setup_df,
            macro_bias,
            bar_close_utc=bar_close_utc,
            trigger_delta=trig_delta,
            swing_left=self.config.swing_left,
            disp_mult=self.config.displacement_mult,
        )
        if kz is None:
            self._latest_status = "🌙 Chờ khung giờ ICT Silver Bullet (03:00–04:30 / 09:30–11:00 NY)"
            return
        if (day_id, kz) in self._silver_bullet_used_windows:
            self._latest_status = f"✅ Đã khớp 1 lệnh Silver Bullet trong cửa sổ {kz}"
            return
        if not zones:
            self._latest_status = f"🔍 Chờ Raid + Displacement FVG Silver Bullet [{kz}] ({macro_bias.upper()})"
            return
        z = zones[-1]
        z_key = (z.side, pd.Timestamp(z.formed_at))
        if z_key in self._silver_bullet_seen_zones:
            self._latest_status = f"🔍 Vùng Silver Bullet [{z.lower:.2f}-{z.upper:.2f}] đã giao dịch"
            return
        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return
        last_close = float(trig_df.iloc[-1]["close"])
        last_open = float(trig_df.iloc[-1]["open"])
        chase = (last_close - z.upper) / cur_atr if z.side == "buy" else (z.lower - last_close) / cur_atr
        if chase > self.config.max_chase_atr or abs(last_close - last_open) / cur_atr > self.config.max_mss_body_atr:
            self._latest_status = f"🛡️ Chặn đuổi giá tại {self.config.poi_kind}"
            if allow_open and quote is not None:
                self._journal(
                    "blocked",
                    {
                        "symbol": self.config.symbol,
                        "flow": self.config.flow_id,
                        "mode": self._execution_mode_tag(use_live),
                        "gate": "chase_filter" if chase > self.config.max_chase_atr else "mss_exhaustion",
                        "reason": self._latest_status,
                        "side": z.side,
                        "bar_time": pd.Timestamp(latest_ts).isoformat(),
                    },
                )
            return
        if not allow_open or quote is None:
            self._latest_status = f"⚡ Tín hiệu Silver Bullet [{kz}: {z.lower:.2f}-{z.upper:.2f}] — chờ nến đóng mới"
            return
        entered = self._execute_entry(
            side=z.side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )
        if entered:
            if len(self._silver_bullet_seen_zones) >= 512:
                self._silver_bullet_seen_zones.clear()
            if len(self._silver_bullet_used_windows) >= 512:
                self._silver_bullet_used_windows.clear()
            self._silver_bullet_seen_zones.add(z_key)
            self._silver_bullet_used_windows.add((day_id, kz))

    def _evaluate_sfp_sweep(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return
        c_last_price = float(trig_df.iloc[-1]["close"])
        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=3))
        confirmation_close = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(confirmation_close.hour), weekday_utc=int(confirmation_close.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()}"
            return
        if self.config.max_macro_adx is not None:
            if len(macro_df) < 28:
                self._latest_status = f"⏳ Chờ đủ dữ liệu {self.config.macro_tf} tính ADX"
                return
            m_adx_s = adx(macro_df, period=14)
            m_adx_v = float(m_adx_s.iloc[-1]) if not m_adx_s.empty else float("nan")
            if not math.isfinite(m_adx_v) or m_adx_v > float(self.config.max_macro_adx):
                self._latest_status = (
                    f"🛡️ Khiên ADX {self.config.macro_tf}: ADX={m_adx_v:.1f} "
                    f"(> {float(self.config.max_macro_adx):.1f}) — thị trường đang chạy xu hướng mạnh"
                )
                return
        if self.config.max_setup_adx is not None:
            if len(setup_df) < 28:
                self._latest_status = f"⏳ Chờ đủ dữ liệu {self.config.setup_tf} tính ADX"
                return
            s_adx_s = adx(setup_df, period=14)
            s_adx_v = float(s_adx_s.iloc[-1]) if not s_adx_s.empty else float("nan")
            if not math.isfinite(s_adx_v) or s_adx_v > float(self.config.max_setup_adx):
                self._latest_status = (
                    f"🛡️ Khiên ADX {self.config.setup_tf}: ADX={s_adx_v:.1f} "
                    f"(> {float(self.config.max_setup_adx):.1f}) — xung lực ngắn hạn mạnh, chặn SFP ngược đà"
                )
                return
        htf_tf = self.config.htf_bias_tf
        if htf_tf:
            raw_htf = (self._latest_closed_frames or {}).get(htf_tf, pd.DataFrame())
            htf_dt = TIMEFRAMES.get(htf_tf)
            if raw_htf is not None and not raw_htf.empty and htf_dt is not None and "datetime" in raw_htf.columns:
                cls_htf = pd.to_datetime(raw_htf["datetime"], utc=True) + htf_dt
                htf_df = raw_htf[cls_htf <= confirmation_close].reset_index(drop=True)
            else:
                htf_df = raw_htf if raw_htf is not None else pd.DataFrame()
            if len(htf_df) < 12:
                self._latest_status = f"⏳ Chờ đủ dữ liệu {htf_tf} cho khiên xu hướng HTF"
                return
            htf_bias = determine_structure_bias(htf_df.tail(80).reset_index(drop=True), left=self.config.swing_left)
            if htf_bias in ("buy", "sell") and htf_bias != macro_bias:
                self._latest_status = (
                    f"🧭 Khiên HTF {htf_tf}: chặn {macro_bias.upper()} ngược cấu trúc {htf_tf} ({htf_bias.upper()})"
                )
                return
        ext_pools = _get_live_pit_external_pools(self.config.symbol, confirmation_close, setup_df)
        req_pool_score, ctx_guard_note = liquidity_context.get_effective_min_pool_score(
            self.config.symbol, c_last_price, confirmation_close
        )
        if self.config.min_pool_score and self.config.min_pool_score > req_pool_score:
            req_pool_score = float(self.config.min_pool_score)
        sfp = find_standalone_sfp_sweep(
            frame_trigger=trig_df,
            bias=macro_bias,
            setup_frame=setup_df,
            macro_frame=macro_df,
            swing_left=self.config.swing_left,
            max_penetration_atr=self.config.max_penetration_atr,
            min_wick_body_ratio=self.config.min_wick_body_ratio,
            eqh_tolerance_atr=self.config.eqh_tolerance_atr,
            min_pool_score=req_pool_score,
            external_pools=ext_pools,
            min_penetration_atr=self.config.min_penetration_atr,
            allow_counter_setup=self.config.allow_counter_setup,
        )
        tier_tag = (
            f"[{sfp.liquidity_pool.tier.upper()} {sfp.liquidity_pool.score:.1f}đ] "
            if sfp.liquidity_pool
            else ""
        )
        target_kind = "SSL (đáy)" if macro_bias == "buy" else "BSL (đỉnh)"
        if not sfp.is_sweep or not sfp.swept_swing or sfp.side != macro_bias:
            guard_suffix = f" | Guard:{ctx_guard_note} (>={req_pool_score:.1f}đ)" if ctx_guard_note else f" (>={req_pool_score:.1f}đ)"
            if sfp.target_swing is not None:
                dist = abs(c_last_price - sfp.target_swing.price)
                lbl = f"{tier_tag}{sfp.liquidity_pool.name}" if sfp.liquidity_pool else target_kind
                self._latest_status = (
                    f"👀 Rình quét {lbl} {sfp.target_swing.price:.2f} "
                    f"(cách {dist:.2f} giá){guard_suffix}"
                )
            else:
                self._latest_status = (
                    f"🔍 Rình quét {target_kind} khung {self.config.setup_tf}/{self.config.macro_tf}{guard_suffix}"
                )
            return

        if self.config.exclude_htf_swing and sfp.liquidity_pool and "HTF Swing" in (sfp.liquidity_pool.name or ""):
            self._latest_status = f"🛡️ Bỏ qua {sfp.liquidity_pool.name} (chỉ bắt mốc cứng Map/Session)"
            if allow_open and quote is not None:
                self._journal(
                    "blocked",
                    {
                        "symbol": self.config.symbol,
                        "flow": self.config.flow_id,
                        "mode": self._execution_mode_tag(use_live),
                        "gate": "htf_swing_excluded",
                        "reason": self._latest_status,
                        "side": sfp.side,
                        "bar_time": pd.Timestamp(latest_ts).isoformat(),
                    },
                )
            return

        pool_info = f"{tier_tag}{sfp.liquidity_pool.name}" if sfp.liquidity_pool else target_kind
        if not allow_open or quote is None:
            self._latest_status = (
                f"⚡ SFP {pool_info} {sfp.swept_swing.price:.2f} trên nến cũ — chờ nến đóng mới"
            )
            return

        z = SMCZone(
            lower=sfp.sweep_price if sfp.side == "buy" else sfp.swept_swing.price,
            upper=sfp.swept_swing.price if sfp.side == "buy" else sfp.sweep_price,
            side=sfp.side,
            kind="sfp_sweep",
            formed_at=latest_ts,
        )
        self._execute_entry(
            side=sfp.side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_ema_pullback(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return
        if len(trig_df) < 52:
            self._latest_status = f"⏳ Chờ đủ 52 nến {self.config.trigger_tf} tính EMA21/50"
            return

        closes = trig_df["close"].astype(float)
        ema21_s = closes.ewm(span=21, adjust=False).mean()
        ema50_s = closes.ewm(span=50, adjust=False).mean()
        e21 = float(ema21_s.iloc[-1])
        e50 = float(ema50_s.iloc[-1])
        prev_e21 = float(ema21_s.iloc[-2])
        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = (
                f"🌙 Chờ phiên {self._allowed_session_text()} | EMA21={e21:.2f}"
            )
            return

        row = trig_df.iloc[-1]
        prev = trig_df.iloc[-2]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        body = abs(c - o)

        if macro_bias == "buy":
            if e21 <= e50:
                self._latest_status = f"⏳ Chờ EMA21 ({e21:.2f}) cắt lên EMA50 ({e50:.2f})"
                return
            touched = (l <= e21 + 0.15 * cur_atr) or (float(prev["low"]) <= prev_e21 + 0.15 * cur_atr)
            sig_ok = touched and c > o and c > e21 and (self.config.displacement_mult * cur_atr <= body <= self.config.max_mss_body_atr * cur_atr)
        else:
            if e21 >= e50:
                self._latest_status = f"⏳ Chờ EMA21 ({e21:.2f}) cắt xuống EMA50 ({e50:.2f})"
                return
            touched = (h >= e21 - 0.15 * cur_atr) or (float(prev["high"]) >= prev_e21 - 0.15 * cur_atr)
            sig_ok = touched and c < o and c < e21 and (self.config.displacement_mult * cur_atr <= body <= self.config.max_mss_body_atr * cur_atr)

        if not sig_ok:
            dist = abs(c - e21)
            self._latest_status = f"👀 Rình hồi EMA21 {e21:.2f} (cách {dist:.2f} giá, {macro_bias.upper()})"
            return

        late_blocked, late_stretch = check_late_session_setup_e21_exhaustion(
            setup_df,
            c,
            macro_bias,
            bar_close_utc,
            self.config.late_session_start_utc,
            self.config.late_session_max_setup_e21_stretch_atr,
        )
        if late_blocked:
            self._latest_status = (
                f"🛡️ Chặn đuối sóng cuối phiên ({self.config.setup_tf} giãn EMA21 "
                f"{late_stretch:.2f} ATR > {self.config.late_session_max_setup_e21_stretch_atr:.2f})"
            )
            return

        if not allow_open or quote is None:
            self._latest_status = f"⚡ EMA21 Pullback ({macro_bias.upper()}) trên nến cũ — chờ nến mới"
            return

        z = SMCZone(lower=l, upper=h, side=macro_bias, kind="ema_pullback", formed_at=latest_ts)
        self._execute_entry(
            side=macro_bias,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_range_breakout(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return
        lb = max(5, int(self.config.breakout_lookback))
        if len(trig_df) < lb + 5:
            self._latest_status = f"⏳ Chờ đủ {lb + 5} nến {self.config.trigger_tf}"
            return

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        win = trig_df.iloc[-(lb + 1) : -1]
        hi_box = float(win["high"].max())
        lo_box = float(win["low"].min())
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()} | Box {lb} nến [{lo_box:.2f}–{hi_box:.2f}]"
            return

        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return

        row = trig_df.iloc[-1]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        prev_c = float(trig_df.iloc[-2]["close"])
        body = abs(c - o)

        if self.config.max_box_width_atr is not None and float(self.config.max_box_width_atr) > 0:
            box_w_atr = (hi_box - lo_box) / cur_atr
            if box_w_atr > float(self.config.max_box_width_atr):
                self._latest_status = (
                    f"🛡️ Hộp {lb} nến quá giãn ({box_w_atr:.2f}x ATR > {self.config.max_box_width_atr:.1f}x) "
                    f"— chờ nén biên độ tích lũy"
                )
                return

        if self.config.max_setup_e21_stretch_atr is not None and len(setup_df) >= 21:
            s_closes_st = setup_df["close"].astype(float)
            s_e21_st = float(s_closes_st.ewm(span=21, adjust=False).mean().iloc[-1])
            s_atr_st = float(atr(setup_df, period=14).iloc[-1])
            if math.isfinite(s_atr_st) and s_atr_st > 0:
                stretch_atr = ((c - s_e21_st) / s_atr_st) if macro_bias == "buy" else ((s_e21_st - c) / s_atr_st)
                if stretch_atr > float(self.config.max_setup_e21_stretch_atr):
                    self._latest_status = (
                        f"🛡️ Anti-Climax {self.config.setup_tf}: giá dãn xa EMA21 {stretch_atr:.2f}x ATR "
                        f"(>{self.config.max_setup_e21_stretch_atr:.1f}x) — chặn đu sóng kiệt sức"
                    )
                    return

        if macro_bias == "buy":
            sig_ok = (
                prev_c <= hi_box
                and c > hi_box
                and c > o
                and (c - hi_box) <= self.config.max_chase_atr * cur_atr
                and body >= self.config.displacement_mult * cur_atr
            )
            target_edge = hi_box
        else:
            sig_ok = (
                prev_c >= lo_box
                and c < lo_box
                and c < o
                and (lo_box - c) <= self.config.max_chase_atr * cur_atr
                and body >= self.config.displacement_mult * cur_atr
            )
            target_edge = lo_box

        if not sig_ok:
            dist = abs(c - target_edge)
            self._latest_status = f"👀 Rình phá biên {lb} nến @ {target_edge:.2f} (cách {dist:.2f} giá, {macro_bias.upper()})"
            return

        if not allow_open or quote is None:
            self._latest_status = f"⚡ Breakout {target_edge:.2f} ({macro_bias.upper()}) trên nến cũ — chờ nến mới"
            return

        z = SMCZone(lower=l, upper=h, side=macro_bias, kind="range_breakout", formed_at=latest_ts)
        self._execute_entry(
            side=macro_bias,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_range_mean_reversion(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()}"
            return

        d1_df = self._latest_closed_frames.get("1d")
        side, z, reason = evaluate_range_mean_reversion_signal(
            trig_df=trig_df,
            setup_df=setup_df,
            macro_df=macro_df,
            d1_df=d1_df,
            max_macro_adx=float(self.config.max_macro_adx if self.config.max_macro_adx is not None else 25.0),
            max_setup_adx=float(self.config.max_setup_adx if self.config.max_setup_adx is not None else 32.0),
            bb_period=int(self.config.bb_period),
            bb_std=float(self.config.bb_std),
            min_setup_e21_stretch_atr=float(self.config.min_setup_e21_stretch_atr),
            d1_trend_align_adx=self.config.d1_trend_align_adx,
            rsi_period=int(self.config.rsi_period),
            require_sweep_confirm=bool(self.config.require_sweep_confirm),
            sweep_lookback_bars=int(self.config.sweep_lookback_bars),
        )
        if side is None or z is None:
            self._latest_status = f"⏳ {reason}"
            return
        if self._is_in_same_side_sl_cooldown(side, bar_close_utc, use_live=use_live, origin_tag=origin_tag):
            sl_cd_h = float(self.config.same_side_sl_cooldown_hours or 0.0)
            self._latest_status = f"🧊 Cooldown {sl_cd_h:.0f}h sau SL {side.upper()}"
            return
        if not allow_open or quote is None or self._last_evaluated_bar_ts == latest_ts:
            self._latest_status = f"✅ Tín hiệu Mean-Reversion {side.upper()} hợp lệ (chờ nến mới/cho phép mở)"
            return
        prev_eval_ts = self._last_evaluated_bar_ts
        self._last_evaluated_bar_ts = latest_ts
        entered = self._execute_entry(
            side=side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )
        if (
            not entered
            and self._last_error
            and self._classify_order_error_gate(self._last_error) == "quote_freshness"
        ):
            self._last_evaluated_bar_ts = prev_eval_ts

    def _evaluate_v_reversal_breakout(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        macro_bias: Bias | None,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        side = self._setup_bias
        if side is None:
            self._latest_status = f"⏳ Chờ {self.config.setup_tf} xác nhận CHoCH đảo chiều"
            return
        if macro_bias == side:
            peer_hint = "B1..B3" if self.config.symbol.strip().casefold() == "btcusdc" else "luồng thuận xu hướng"
            self._latest_status = (
                f"🛡️ {self.config.setup_tf} đồng pha {self.config.macro_tf} ({side.upper()}) — nhường {peer_hint}"
            )
            return

        lb = max(5, int(self.config.breakout_lookback))
        if len(trig_df) < lb + 5 or len(setup_df) < 25 or len(macro_df) < 25:
            self._latest_status = (
                f"⏳ Chờ đủ dữ liệu ({lb + 5} nến {self.config.trigger_tf}, 25 nến {self.config.setup_tf}/{self.config.macro_tf})"
            )
            return

        setup_closes = setup_df["close"].astype(float)
        setup_e21 = float(setup_closes.ewm(span=21, adjust=False).mean().iloc[-1])
        setup_c = float(setup_closes.iloc[-1])
        if (side == "buy" and setup_c <= setup_e21) or (side == "sell" and setup_c >= setup_e21):
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} đóng vượt EMA21 ({setup_e21:.2f}, {side.upper()})"
            )
            return

        stretch_val = 0.0
        min_stretch = float(self.config.min_stretch_atr or 0.0)
        max_ov_e21 = self.config.max_macro_e21_overshoot_atr
        if min_stretch > 0.0 or max_ov_e21 is not None:
            macro_closes = macro_df["close"].astype(float)
            macro_e21 = float(macro_closes.ewm(span=21, adjust=False).mean().iloc[-1])
            macro_atr = float(atr(macro_df, period=14).iloc[-1])
            if not math.isfinite(macro_atr) or macro_atr <= 0:
                return
            if min_stretch > 0.0:
                recent_setup = setup_df.tail(24)
                if side == "buy":
                    stretch_val = (macro_e21 - float(recent_setup["low"].min())) / macro_atr
                else:
                    stretch_val = (float(recent_setup["high"].max()) - macro_e21) / macro_atr
                if stretch_val < min_stretch:
                    self._latest_status = (
                        f"⏳ Giãn {self.config.macro_tf} mới đạt {stretch_val:.2f}x ATR (< {min_stretch:.1f}x) — chưa đủ sóng V"
                    )
                    return
            if max_ov_e21 is not None:
                cur_c = float(trig_df.iloc[-1]["close"])
                ov_val = ((cur_c - macro_e21) / macro_atr) if side == "buy" else ((macro_e21 - cur_c) / macro_atr)
                if ov_val > float(max_ov_e21):
                    self._latest_status = (
                        f"🛡️ Giá đã vượt quá EMA21 {self.config.macro_tf} {ov_val:.2f}x ATR (> {float(max_ov_e21):.2f}x) — bỏ qua đuổi cuối sóng V"
                    )
                    return

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        win = trig_df.iloc[-(lb + 1) : -1]
        hi_box = float(win["high"].max())
        lo_box = float(win["low"].min())
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()} | Box {lb} nến [{lo_box:.2f}–{hi_box:.2f}]"
            return

        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return

        row = trig_df.iloc[-1]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        prev_c = float(trig_df.iloc[-2]["close"])
        body = abs(c - o)

        if side == "buy":
            sig_ok = (
                prev_c <= hi_box
                and c > hi_box
                and c > o
                and (c - hi_box) <= self.config.max_chase_atr * cur_atr
                and body >= self.config.displacement_mult * cur_atr
            )
            target_edge = hi_box
        else:
            sig_ok = (
                prev_c >= lo_box
                and c < lo_box
                and c < o
                and (lo_box - c) <= self.config.max_chase_atr * cur_atr
                and body >= self.config.displacement_mult * cur_atr
            )
            target_edge = lo_box

        if not sig_ok:
            stretch_txt = f", stretch={stretch_val:.2f}x" if min_stretch > 0.0 else ""
            self._latest_status = (
                f"👀 Rình V-Breakout {side.upper()} vượt {target_edge:.2f} (Box {lb} nến{stretch_txt})"
            )
            return

        if not allow_open or quote is None:
            self._latest_status = f"⚡ V-Breakout {target_edge:.2f} ({side.upper()}) trên nến cũ — chờ nến mới"
            return

        z = SMCZone(lower=l, upper=h, side=side, kind="range_breakout", formed_at=latest_ts)
        self._execute_entry(
            side=side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_swing_sweep_div(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame | None = None,
        macro_bias: Bias | None = None,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        sw = max(1, int(self.config.swing_left))
        div_lb = max(15, int(self.config.div_lookback_bars))
        rsi_p = max(5, int(self.config.rsi_period))
        min_rsi_diff = float(self.config.min_rsi_diff)
        ext_lo = float(self.config.rsi_extreme_low)
        ext_hi = float(self.config.rsi_extreme_high)
        min_mid_cool = float(self.config.min_rsi_mid_cool)
        min_pen = float(self.config.min_penetration_atr)
        max_pen = float(self.config.max_penetration_atr)
        min_wick = float(self.config.min_wick_body_ratio)

        min_bars = max(div_lb + 5, rsi_p + 10, 2 * sw + 10)
        if len(trig_df) < min_bars:
            self._latest_status = f"⏳ Chờ đủ {min_bars} nến {self.config.trigger_tf} để quét Swing + RSI"
            return

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()} | ({self.config.trigger_tf})"
            return

        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return

        o_a = trig_df["open"].to_numpy(dtype=float)
        h_a = trig_df["high"].to_numpy(dtype=float)
        l_a = trig_df["low"].to_numpy(dtype=float)
        c_a = trig_df["close"].to_numpy(dtype=float)
        r_a = wilder_rsi(trig_df["close"].astype(float), period=rsi_p).to_numpy(dtype=float)

        n = len(trig_df)
        i = n - 1
        o, h, l, c = float(o_a[i]), float(h_a[i]), float(l_a[i]), float(c_a[i])
        rng, body = max(h - l, 1e-9), max(abs(c - o), 1e-9)
        bw, sw_w = min(o, c) - l, h - max(o, c)

        w = 2 * sw + 1
        sw_lo = np.zeros(n, dtype=bool)
        sw_hi = np.zeros(n, dtype=bool)
        sw_lo[sw : n - sw] = l_a[sw : n - sw] <= np.lib.stride_tricks.sliding_window_view(l_a, w).min(axis=1)
        sw_hi[sw : n - sw] = h_a[sw : n - sw] >= np.lib.stride_tricks.sliding_window_view(h_a, w).max(axis=1)

        p_end = i - (sw + 1)
        p_start = max(rsi_p + 1, i - div_lb)
        if p_end <= p_start:
            return

        sweep_cands: list[tuple[Bias, int, float]] = []
        allow_dbl = bool(self.config.allow_double_sweep)
        if bw > 0 and (bw / body >= min_wick or bw / rng >= 0.35):
            pivs = np.nonzero(sw_lo[p_start:p_end])[0] + p_start
            for p1 in pivs[::-1][:3]:
                pl = float(l_a[p1])
                mid_l = l_a[p1 + 1 : i]
                if allow_dbl:
                    mid_c = c_a[p1 + 1 : i]
                    eff_pl = min(pl, float(mid_l.min())) if len(mid_l) > 0 else pl
                    intact_ok = len(mid_c) == 0 or float(mid_c.min()) >= pl
                else:
                    eff_pl = pl
                    intact_ok = len(mid_l) == 0 or float(mid_l.min()) >= pl
                if (
                    intact_ok
                    and l < eff_pl - min_pen * cur_atr
                    and c > pl
                    and (pl - l) <= max_pen * cur_atr
                ):
                    sweep_cands.append(("buy", int(p1), pl))
                    break

        if sw_w > 0 and (sw_w / body >= min_wick or sw_w / rng >= 0.35):
            pivs = np.nonzero(sw_hi[p_start:p_end])[0] + p_start
            for p1 in pivs[::-1][:3]:
                ph = float(h_a[p1])
                mid_h = h_a[p1 + 1 : i]
                if allow_dbl:
                    mid_c = c_a[p1 + 1 : i]
                    eff_ph = max(ph, float(mid_h.max())) if len(mid_h) > 0 else ph
                    intact_ok = len(mid_c) == 0 or float(mid_c.max()) <= ph
                else:
                    eff_ph = ph
                    intact_ok = len(mid_h) == 0 or float(mid_h.max()) <= ph
                if (
                    intact_ok
                    and h > eff_ph + min_pen * cur_atr
                    and c < ph
                    and (h - ph) <= max_pen * cur_atr
                ):
                    sweep_cands.append(("sell", int(p1), ph))
                    break

        if not sweep_cands:
            self._latest_status = (
                f"👀 Rình quét Intact Swing ({self.config.trigger_tf}, left={sw}) + phân kỳ RSI({rsi_p})"
            )
            return

        rsi_cur = float(r_a[i])
        div_passed: list[tuple[float, Bias, int, float, float]] = []
        div_only_passed: list[tuple[float, Bias, int, float, float]] = []
        for c_sd, c_p1, c_px in sweep_cands:
            c_rp1 = float(r_a[c_p1])
            c_div_ok = (
                (rsi_cur > c_rp1 + min_rsi_diff) and (c_rp1 <= ext_lo)
                if c_sd == "buy"
                else (rsi_cur < c_rp1 - min_rsi_diff) and (c_rp1 >= ext_hi)
            )
            if not c_div_ok:
                continue
            div_only_passed.append((abs(rsi_cur - c_rp1), c_sd, c_p1, c_px, c_rp1))
            if min_mid_cool > 0.0:
                mid_s = r_a[c_p1 + 1 : i]
                if len(mid_s) == 0:
                    continue
                mc_val = (float(np.nanmax(mid_s)) - c_rp1) if c_sd == "buy" else (c_rp1 - float(np.nanmin(mid_s)))
                if not math.isfinite(mc_val) or mc_val < min_mid_cool:
                    continue
            div_passed.append((abs(rsi_cur - c_rp1), c_sd, c_p1, c_px, c_rp1))

        if div_passed:
            div_passed.sort(key=lambda x: x[0], reverse=True)
            _, cand_side, swept_p1, swept_px, rsi_p1 = div_passed[0]
            div_ok = True
        elif div_only_passed:
            div_only_passed.sort(key=lambda x: x[0], reverse=True)
            _, cand_side, swept_p1, swept_px, rsi_p1 = div_only_passed[0]
            div_ok = True
        else:
            cand_side, swept_p1, swept_px = sweep_cands[0]
            rsi_p1 = float(r_a[swept_p1])
            div_ok = False

        if not div_ok:
            self._latest_status = (
                f"⏳ Đã quét Swing {cand_side.upper()} @ {swept_px:.2f} nhưng thiếu phân kỳ RSI cực trị "
                f"(RSI {rsi_p1:.1f}->{rsi_cur:.1f})"
            )
            return

        if min_mid_cool > 0.0:
            mid_slice = r_a[swept_p1 + 1 : i]
            if len(mid_slice) == 0:
                mid_cool = 0.0
            elif cand_side == "buy":
                mid_cool = float(np.nanmax(mid_slice)) - rsi_p1
            else:
                mid_cool = rsi_p1 - float(np.nanmin(mid_slice))
            if not math.isfinite(mid_cool) or mid_cool < min_mid_cool:
                self._latest_status = (
                    f"⏳ Chặn phân kỳ giả dính chùm {cand_side.upper()} @ {swept_px:.2f} "
                    f"(RSI giữa chỉ hạ nhiệt {mid_cool:.1f} < {min_mid_cool:.1f}đ)"
                )
                return

        min_cnt_stretch = self.config.counter_htf_min_macro_stretch_atr
        if (
            min_cnt_stretch is not None
            and macro_bias in ("buy", "sell")
            and self._setup_bias == macro_bias
            and cand_side != macro_bias
        ):
            if macro_df is None or len(macro_df) < 21:
                self._latest_status = (
                    f"🛡️ Chặn {cand_side.upper()} ngược {self.config.setup_tf}+{self.config.macro_tf}: "
                    f"thiếu dữ liệu {self.config.macro_tf}"
                )
                return
            m_closes = macro_df["close"].astype(float)
            m_e21 = float(m_closes.ewm(span=21, adjust=False).mean().iloc[-1])
            m_atr = float(atr(macro_df, period=14).iloc[-1])
            if not math.isfinite(m_atr) or m_atr <= 0 or not math.isfinite(m_e21):
                self._latest_status = (
                    f"🛡️ Chặn {cand_side.upper()} ngược {self.config.setup_tf}+{self.config.macro_tf}: "
                    f"ATR/EMA21 {self.config.macro_tf} không hợp lệ"
                )
                return
            stretch_atr = ((c - m_e21) / m_atr) if cand_side == "sell" else ((m_e21 - c) / m_atr)
            if stretch_atr < float(min_cnt_stretch):
                self._latest_status = (
                    f"🛡️ Chặn {cand_side.upper()} cản tàu ({self.config.setup_tf}+{self.config.macro_tf}="
                    f"{macro_bias.upper()}): giãn EMA21_{self.config.macro_tf} {stretch_atr:.2f}x < {float(min_cnt_stretch):.2f}x ATR"
                )
                return

        if not allow_open or quote is None:
            self._latest_status = (
                f"⚡ Tín hiệu Sweep+RSI Div {cand_side.upper()} @ {swept_px:.2f} trên nến cũ — chờ nến mới"
            )
            return

        z = SMCZone(
            lower=l if cand_side == "buy" else swept_px,
            upper=swept_px if cand_side == "buy" else h,
            side=cand_side,
            kind="sfp_sweep",
            formed_at=latest_ts,
        )
        self._execute_entry(
            side=cand_side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_liq_breakout(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return
        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        htf_tf = self.config.htf_bias_tf
        if htf_tf:
            raw_htf = (self._latest_closed_frames or {}).get(htf_tf, pd.DataFrame())
            htf_dt = TIMEFRAMES.get(htf_tf)
            if raw_htf is not None and not raw_htf.empty and htf_dt is not None and "datetime" in raw_htf.columns:
                cls_htf = pd.to_datetime(raw_htf["datetime"], utc=True) + htf_dt
                htf_df = raw_htf[cls_htf <= bar_close_utc].reset_index(drop=True)
            else:
                htf_df = raw_htf if raw_htf is not None else pd.DataFrame()
            if len(htf_df) < 12:
                self._latest_status = f"⏳ Chờ đủ dữ liệu {htf_tf} cho khiên xu hướng HTF"
                return
            htf_bias = determine_structure_bias(htf_df.tail(80).reset_index(drop=True), left=self.config.swing_left)
            if htf_bias != macro_bias:
                self._latest_status = (
                    f"🧭 Khiên HTF {htf_tf}: cấu trúc ({(htf_bias or '-').upper()}) "
                    f"chưa đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
                )
                return
        if len(trig_df) < 40:
            self._latest_status = f"⏳ Chờ đủ 40 nến {self.config.trigger_tf}"
            return
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()}"
            return

        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return

        row = trig_df.iloc[-1]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        prev_c = float(trig_df.iloc[-2]["close"])
        body = abs(c - o)
        rng = max(h - l, 1e-9)

        if self.config.max_setup_e21_stretch_atr is not None and len(setup_df) >= 21:
            s_closes_st = setup_df["close"].astype(float)
            s_e21_st = float(s_closes_st.ewm(span=21, adjust=False).mean().iloc[-1])
            s_atr_st = float(atr(setup_df, period=14).iloc[-1])
            if math.isfinite(s_atr_st) and s_atr_st > 0:
                stretch_atr = ((c - s_e21_st) / s_atr_st) if macro_bias == "buy" else ((s_e21_st - c) / s_atr_st)
                if stretch_atr > float(self.config.max_setup_e21_stretch_atr):
                    self._latest_status = (
                        f"🛡️ Anti-Climax {self.config.setup_tf}: giá dãn xa EMA21 {stretch_atr:.2f}x ATR "
                        f"(>{self.config.max_setup_e21_stretch_atr:.1f}x) — chặn đu sóng kiệt sức"
                    )
                    return

        recent_sl_entries: list[float] = []
        pool_cd_h = float(self.config.failed_pool_cooldown_hours or 0.0)
        if pool_cd_h > 0:
            now_ref_msc = int(bar_close_utc.timestamp() * 1000)
            since_cd_msc = max(0, now_ref_msc - int(pool_cd_h * 3_600_000))
            for tr_prev, c_note, part_done, _, _ in self._iter_flow_closed_trades_since(since_cd_msc, origin_tag):
                if tr_prev.position.side != macro_bias:
                    continue
                if self._is_true_stop_loss_trade(tr_prev, close_note=c_note, partial_tp_done=part_done):
                    recent_sl_entries.append(float(tr_prev.position.entry_price))

        s_sub = setup_df.tail(120).reset_index(drop=True)
        m_sub = macro_df.tail(80).reset_index(drop=True)
        t_sub = trig_df.tail(141).reset_index(drop=True)
        ext_pools = _get_live_pit_external_pools(self.config.symbol, bar_close_utc, s_sub)
        pools = find_liquidity_pools(
            t_sub,
            s_sub,
            m_sub,
            swing_left=self.config.swing_left,
            eqh_tolerance_atr=self.config.eqh_tolerance_atr,
            external_pools=ext_pools,
        )

        target_pool_side = "sell" if macro_bias == "buy" else "buy"
        min_sc = float(self.config.min_pool_score or 0.0)
        eligible_pools = [
            p for p in pools
            if p.tier == "major"
            and p.side == target_pool_side
            and float(p.score) >= min_sc
            and not (self.config.exclude_htf_swing and "HTF Swing" in (p.name or ""))
        ]

        dir_ok = (c > o and c > prev_c) if macro_bias == "buy" else (c < o and c < prev_c)
        impulse_ok = (
            dir_ok
            and body >= float(self.config.displacement_mult) * cur_atr
            and (body / rng) >= float(self.config.min_body_ratio)
        )

        cands: list[tuple[float, float, float, str]] = []
        sl_prox_tol = (float(self.config.max_chase_atr) + 0.5) * cur_atr
        if impulse_ok:
            for p in eligible_pools:
                px = float(p.price)
                crossed = (prev_c <= px < c) if macro_bias == "buy" else (c < px <= prev_c)
                if not crossed:
                    continue
                if recent_sl_entries and any(abs(ep_prev - px) <= sl_prox_tol for ep_prev in recent_sl_entries):
                    continue
                pen = (c - px) / cur_atr if macro_bias == "buy" else (px - c) / cur_atr
                if float(self.config.min_penetration_atr) <= pen <= float(self.config.max_chase_atr):
                    cands.append((float(p.score), -pen, px, str(p.name or p.kind)))

        if not cands:
            ahead = [
                p for p in eligible_pools
                if (float(p.price) >= c if macro_bias == "buy" else float(p.price) <= c)
            ]
            if ahead:
                nearest = min(ahead, key=lambda p: abs(float(p.price) - c))
                dist = abs(float(nearest.price) - c)
                self._latest_status = (
                    f"👀 Rình phá mỏ [{nearest.score:.1f}đ] {nearest.name or nearest.kind} @ {nearest.price:.2f} "
                    f"(cách {dist:.2f} giá, {macro_bias.upper()})"
                )
            else:
                kind_lbl = "BSL (đỉnh)" if macro_bias == "buy" else "SSL (đáy)"
                self._latest_status = f"🔍 Rình phá mỏ {kind_lbl} (>={min_sc:.1f}đ, {macro_bias.upper()})"
            return

        cands.sort(reverse=True)
        best_sc, _, lvl_px, lvl_name = cands[0]
        if not allow_open or quote is None:
            self._latest_status = (
                f"⚡ Phá mỏ [{best_sc:.1f}đ] {lvl_name} @ {lvl_px:.2f} ({macro_bias.upper()}) trên nến cũ — chờ nến mới"
            )
            return

        zl = min(l, lvl_px) if macro_bias == "buy" else lvl_px
        zu = lvl_px if macro_bias == "buy" else max(h, lvl_px)
        z = SMCZone(lower=zl, upper=zu, side=macro_bias, kind="liq_breakout", formed_at=latest_ts)
        self._execute_entry(
            side=macro_bias,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _evaluate_liq_flip_retest(
        self,
        *,
        quote: Quote | None,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        macro_bias: Bias,
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return
        if len(trig_df) < 45:
            self._latest_status = f"⏳ Chờ đủ 45 nến {self.config.trigger_tf}"
            return

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        setup_delta = TIMEFRAMES.get(self.config.setup_tf, pd.Timedelta(hours=1))
        macro_delta = TIMEFRAMES.get(self.config.macro_tf, pd.Timedelta(hours=4))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(bar_close_utc.hour), weekday_utc=int(bar_close_utc.weekday())):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()}"
            return

        atr_arr = atr(trig_df, period=14).to_numpy(dtype=float)
        cur_atr = float(atr_arr[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return

        o_arr = trig_df["open"].to_numpy(dtype=float)
        h_arr = trig_df["high"].to_numpy(dtype=float)
        l_arr = trig_df["low"].to_numpy(dtype=float)
        c_arr = trig_df["close"].to_numpy(dtype=float)
        t_open_utc = pd.to_datetime(trig_df["datetime"], utc=True)
        s_close_utc = pd.to_datetime(setup_df["datetime"], utc=True) + setup_delta
        m_close_utc = pd.to_datetime(macro_df["datetime"], utc=True) + macro_delta

        i = len(trig_df) - 1
        h, l, c = float(h_arr[i]), float(l_arr[i]), float(c_arr[i])
        retest_ttl = max(2, int(self.config.retest_window_bars))
        b_min = max(25, i - retest_ttl)
        target_pool_side = "sell" if macro_bias == "buy" else "buy"
        min_sc = float(self.config.min_pool_score or 0.0)
        disp_m = float(self.config.displacement_mult)
        min_pen = float(self.config.min_penetration_atr)
        max_pen = float(self.config.max_penetration_atr)
        ret_tol = float(self.config.retest_tol_atr)
        max_ch = float(self.config.max_chase_atr)

        def _bar_bounces_flip(k: int, b_idx: int, px: float) -> bool:
            ak = float(atr_arr[k])
            if not math.isfinite(ak) or ak <= 0:
                return False
            ok_v, hk_v, lk_v, ck_v = float(o_arr[k]), float(h_arr[k]), float(l_arr[k]), float(c_arr[k])
            if (macro_bias == "buy" and ck_v <= ok_v) or (macro_bias == "sell" and ck_v >= ok_v):
                return False
            if abs(ck_v - ok_v) < 0.25 * ak:
                return False
            mid_c = c_arr[b_idx + 1 : k + 1]
            if macro_bias == "buy":
                if float(np.min(mid_c)) < px - max_pen * ak:
                    return False
                dip_lo = min(lk_v, float(l_arr[k - 1])) if k - 1 > b_idx else lk_v
                if not (px - max_pen * ak <= dip_lo <= px + ret_tol * ak):
                    return False
                return px < ck_v <= px + max_ch * ak
            if float(np.max(mid_c)) > px + max_pen * ak:
                return False
            spike_hi = max(hk_v, float(h_arr[k - 1])) if k - 1 > b_idx else hk_v
            if not (px - ret_tol * ak <= spike_hi <= px + max_pen * ak):
                return False
            return px - max_ch * ak <= ck_v < px

        best_flip: tuple[int, float, float, str] | None = None
        watching_flip: tuple[float, float, str] | None = None

        for b in range(i - 2, b_min - 1, -1):
            b_atr = float(atr_arr[b])
            if not math.isfinite(b_atr) or b_atr <= 0:
                continue
            b_o, b_c, b_prev_c = float(o_arr[b]), float(c_arr[b]), float(c_arr[b - 1])
            b_dir_ok = (b_c > b_o and b_c > b_prev_c) if macro_bias == "buy" else (b_c < b_o and b_c < b_prev_c)
            if not b_dir_ok or abs(b_c - b_o) < disp_m * b_atr:
                continue

            b_open = t_open_utc.iloc[b]
            b_close = b_open + trig_delta
            idx_s_b = int(s_close_utc.searchsorted(b_close, side="right"))
            idx_m_b = int(m_close_utc.searchsorted(b_close, side="right"))
            if idx_s_b < 12 or idx_m_b < 12:
                continue
            t_sub_b = trig_df.iloc[max(0, b - 140) : b + 1].reset_index(drop=True)
            s_sub_b = setup_df.iloc[max(0, idx_s_b - 120) : idx_s_b].reset_index(drop=True)
            m_sub_b = macro_df.iloc[max(0, idx_m_b - 80) : idx_m_b].reset_index(drop=True)
            ext_b = _get_live_pit_external_pools(self.config.symbol, b_close, s_sub_b)
            pools_b = find_liquidity_pools(
                t_sub_b,
                s_sub_b,
                m_sub_b,
                swing_left=self.config.swing_left,
                eqh_tolerance_atr=self.config.eqh_tolerance_atr,
                external_pools=ext_b,
            )
            broken_b: list[tuple[float, float, str]] = []
            for p in pools_b:
                if p.tier != "major" or p.side != target_pool_side or float(p.score) < min_sc:
                    continue
                if self.config.exclude_htf_swing and "HTF Swing" in (p.name or ""):
                    continue
                px = float(p.price)
                crossed = (b_prev_c <= px < b_c) if macro_bias == "buy" else (b_c < px <= b_prev_c)
                if not crossed:
                    continue
                b_pen = (b_c - px) / b_atr if macro_bias == "buy" else (px - b_c) / b_atr
                if b_pen >= min_pen:
                    broken_b.append((float(p.score), px, str(p.name or p.kind)))

            broken_b.sort(reverse=True)
            for sc, px, name in broken_b:
                mid_c_now = c_arr[b + 1 : i + 1]
                still_held = (
                    float(np.min(mid_c_now)) >= px - max_pen * cur_atr
                    if macro_bias == "buy"
                    else float(np.max(mid_c_now)) <= px + max_pen * cur_atr
                )
                if not still_held:
                    continue
                if any(_bar_bounces_flip(k_prev, b, px) for k_prev in range(b + 2, i)):
                    continue
                if watching_flip is None:
                    watching_flip = (px, sc, name)
                if _bar_bounces_flip(i, b, px):
                    best_flip = (b, px, sc, name)
                    break
            if best_flip is not None:
                break

        if best_flip is None:
            if watching_flip is not None:
                w_px, w_sc, w_name = watching_flip
                dist = abs(c - w_px)
                self._latest_status = (
                    f"👀 Chờ retest S/R Flip [{w_sc:.1f}đ] {w_name} @ {w_px:.2f} "
                    f"(cách {dist:.2f} giá, {macro_bias.upper()})"
                )
            else:
                kind_lbl = "BSL (đỉnh)" if macro_bias == "buy" else "SSL (đáy)"
                self._latest_status = (
                    f"🔍 Rình phá & hồi retest mỏ {kind_lbl} (>={min_sc:.1f}đ, cửa sổ {retest_ttl} nến {self.config.trigger_tf})"
                )
            return

        _, lvl_px, lvl_sc, lvl_name = best_flip
        if not allow_open or quote is None:
            self._latest_status = (
                f"⚡ S/R Flip [{lvl_sc:.1f}đ] {lvl_name} @ {lvl_px:.2f} ({macro_bias.upper()}) trên nến cũ — chờ nến mới"
            )
            return

        zl = min(l, lvl_px) if macro_bias == "buy" else lvl_px
        zu = lvl_px if macro_bias == "buy" else max(h, lvl_px)
        z = SMCZone(lower=zl, upper=zu, side=macro_bias, kind="liq_flip_retest", formed_at=latest_ts)
        self._execute_entry(
            side=macro_bias,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

    def _iter_flow_closed_trades_since(
        self,
        since_msc: int,
        origin_tag: str,
    ) -> list[tuple[Any, str | None, bool, str, bool]]:
        sym_cf = self.config.symbol.strip().casefold()
        allowed_origins = self._flow_matching_origins(origin_tag)
        results: list[tuple[Any, str | None, bool, str, bool]] = []
        seen_store_keys: set[str] = set()
        seen_trade_keys: set[tuple[str, int]] = set()
        live_store = getattr(self.live_executor, "store", None) if self.live_executor is not None else None
        for st_obj, is_live_st in ((self.store, False), (live_store, True)):
            if st_obj is None or not hasattr(st_obj, "get_history_closed_since"):
                continue
            raw_p = getattr(st_obj, "db_path", None)
            st_key = str(Path(raw_p).resolve()) if raw_p is not None and str(raw_p) != ":memory:" else f"id:{id(st_obj)}"
            if st_key in seen_store_keys:
                continue
            seen_store_keys.add(st_key)
            try:
                trades = list(st_obj.get_history_closed_since(since_msc))
            except Exception:
                continue
            if not trades:
                continue
            st_ccy = "USD"
            if not is_live_st:
                st_ccy = str(getattr(self.service, "account_currency", "USD") or "USD").strip().upper() or "USD"
                if hasattr(st_obj, "get_account"):
                    try:
                        acc_obj = st_obj.get_account()
                        cand_ccy = getattr(acc_obj, "currency", None)
                        if isinstance(cand_ccy, str) and cand_ccy.strip():
                            st_ccy = cand_ccy.strip().upper()
                    except Exception:
                        pass
            pids = [tr.position.position_id for tr in trades]
            notes_map: dict[str, dict[str, Any]] = {}
            if hasattr(st_obj, "get_close_notes_bulk"):
                try:
                    cand_n = st_obj.get_close_notes_bulk(pids)
                    if isinstance(cand_n, dict):
                        notes_map = cand_n
                except Exception:
                    notes_map = {}
            origins_map: dict[str, str] | None = None
            if hasattr(st_obj, "get_position_origins_bulk"):
                try:
                    cand_o = st_obj.get_position_origins_bulk(pids)
                    if isinstance(cand_o, dict):
                        origins_map = cand_o
                except Exception:
                    origins_map = None
            for tr in trades:
                if tr.position.symbol.strip().casefold() != sym_cf:
                    continue
                pid = str(tr.position.position_id)
                prev_origin = ""
                if origins_map is not None:
                    prev_origin = str(origins_map.get(pid, "") or "").strip().lower()
                elif hasattr(st_obj, "get_position_origin"):
                    try:
                        prev_origin = str(st_obj.get_position_origin(pid) or "").strip().lower()
                    except Exception:
                        prev_origin = ""
                if prev_origin == "manual":
                    continue
                if is_live_st:
                    if prev_origin not in allowed_origins:
                        continue
                elif prev_origin and prev_origin not in ("legacy", "unknown") and prev_origin not in allowed_origins:
                    continue
                dedup_k = (pid, int(getattr(tr, "closed_at_msc", 0) or 0))
                if dedup_k in seen_trade_keys:
                    continue
                seen_trade_keys.add(dedup_k)
                c_note = str((notes_map.get(pid) or {}).get("close_note") or "").strip() or None
                part_done = False
                if hasattr(st_obj, "get_position_lifecycle"):
                    try:
                        lc = st_obj.get_position_lifecycle(pid)
                        if isinstance(lc, dict) and lc.get("partial_tp_done"):
                            part_done = True
                    except Exception:
                        part_done = False
                results.append((tr, c_note, part_done, st_ccy, not is_live_st))
        return results

    @staticmethod
    def _is_true_stop_loss_trade(
        tr: Any,
        *,
        close_note: str | None = None,
        partial_tp_done: bool = False,
    ) -> bool:
        return (
            classify_close_outcome(
                tr.reason,
                tr.realized_pnl,
                side=tr.position.side,
                entry_price=tr.position.entry_price,
                stop_loss=tr.position.stop_loss,
                symbol=tr.position.symbol,
                exit_price=tr.exit_price,
                partial_tp_done=partial_tp_done,
                close_note=close_note,
            )
            == "stop_loss"
        )

    def _is_in_same_side_sl_cooldown(
        self,
        side: Bias,
        ref_utc: pd.Timestamp,
        *,
        use_live: bool,
        origin_tag: str,
    ) -> bool:
        sl_cd_h = float(self.config.same_side_sl_cooldown_hours or 0.0)
        if sl_cd_h <= 0:
            return False
        now_ref_msc = int(pd.to_datetime(ref_utc, utc=True).timestamp() * 1000)
        since_cd_msc = max(0, now_ref_msc - int(sl_cd_h * 3_600_000))
        for tr_prev, c_note, part_done, _, _ in self._iter_flow_closed_trades_since(since_cd_msc, origin_tag):
            if tr_prev.position.side != side:
                continue
            if self._is_true_stop_loss_trade(tr_prev, close_note=c_note, partial_tp_done=part_done):
                return True
        return False

    def _enforce_paper_flow_daily_stop(
        self,
        *,
        ref_msc: int,
        quote: Quote,
        origin_tag: str,
    ) -> None:
        sym_up = self.config.symbol.strip().upper()
        is_multi_pillar = any(
            k in sym_up for k in ("XAU", "GOLD", "BTC", "USTEC", "NAS100", "USOIL", "WTI")
        )
        if not is_multi_pillar:
            return
        day_start_msc = (int(ref_msc) // 86_400_000) * 86_400_000
        recent_today = self._iter_flow_closed_trades_since(day_start_msc, origin_tag)
        if not recent_today:
            return
        acc_ccy = str(getattr(self.service, "account_currency", "USD") or "USD").strip().upper() or "USD"
        try:
            cur_eq = self.service.current_equity(quote_override=quote)
        except Exception:
            try:
                cur_eq = self.store.get_account().balance
            except Exception:
                return
        eq_usd = (cur_eq / Decimal("100")) if acc_ccy in CENT_ACCOUNT_CURRENCIES else cur_eq
        if not isinstance(eq_usd, Decimal) or not eq_usd.is_finite() or eq_usd <= Decimal("0"):
            return
        one_r_usd = eq_usd * TRADE_RISK_FRACTION
        if one_r_usd <= Decimal("0"):
            return
        today_pnl_usd = Decimal("0")
        today_r = Decimal("0")
        for tr, _, part_done, st_ccy, is_iso in recent_today:
            row_ccy = getattr(tr, "pnl_currency", None) or (st_ccy if not is_iso else None)
            pnl_usd, _, _ = normalize_closed_trade_pnl(
                tr.realized_pnl,
                pnl_currency=row_ccy,
                symbol=tr.position.symbol,
                entry_price=tr.position.entry_price,
                exit_price=tr.exit_price,
                volume=tr.position.volume,
                is_isolated_paper=is_iso,
                account_currency_hint=st_ccy,
            )
            today_pnl_usd += pnl_usd
            ir_dec: Decimal | None = None
            if is_iso and hasattr(self.store, "get_position_lifecycle"):
                try:
                    lc = self.store.get_position_lifecycle(tr.position.position_id)
                    if isinstance(lc, dict) and isinstance(lc.get("initial_risk"), Decimal) and lc["initial_risk"] > Decimal("0"):
                        ir_dec = lc["initial_risk"]
                except Exception:
                    ir_dec = None
            if (
                ir_dec is not None
                and ir_dec > Decimal("0")
                and not part_done
                and tr.position.entry_price > Decimal("0")
                and tr.exit_price > Decimal("0")
            ):
                diff_dec = (
                    (tr.exit_price - tr.position.entry_price)
                    if tr.position.side == "buy"
                    else (tr.position.entry_price - tr.exit_price)
                )
                today_r += diff_dec / ir_dec
            else:
                today_r += pnl_usd / one_r_usd
        if today_pnl_usd <= (FLOW_DAILY_STOP_R * one_r_usd) or today_r <= FLOW_DAILY_STOP_R:
            raise PaperTradingError(
                f"🛡️ Ngắt mạch ngày luồng {origin_tag} ({self.config.symbol}): Lỗ đã chốt hôm nay ({today_pnl_usd:.2f} USD, {today_r:.2f}R) "
                f"chạm ngưỡng {FLOW_DAILY_STOP_R}R."
            )

    def _snap_target_price(self, target_val: Decimal) -> Decimal:
        if hasattr(self.service, "_get_supported_spec"):
            try:
                spec_obj = self.service._get_supported_spec(self.config.symbol)
                ticks = (target_val / spec_obj.tick_size).to_integral_value()
                return (ticks * spec_obj.tick_size).quantize(Decimal(1).scaleb(-spec_obj.digits))
            except Exception:
                pass
        raw_spec = CENT_SYMBOL_SPECS.get(self.config.symbol)
        if raw_spec is None:
            sym_u = self.config.symbol.strip().upper()
            raw_spec = next((v for k, v in CENT_SYMBOL_SPECS.items() if k.upper() == sym_u), None)
        if raw_spec is not None:
            tick_sz = Decimal(str(raw_spec["trade_tick_size"]))
            digits = int(raw_spec.get("digits", 2))
            if tick_sz > Decimal("0"):
                steps = (target_val / tick_sz).quantize(Decimal("1"))
                return (steps * tick_sz).quantize(Decimal(1).scaleb(-digits))
        return target_val

    def _execute_entry(
        self,
        *,
        side: Bias,
        zone: SMCZone,
        quote: Quote,
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        use_live: bool,
        origin_tag: str,
        adjust_tp_barriers: bool,
    ) -> bool:
        bar_iso = pd.Timestamp(trig_df.iloc[-1]["datetime"]).isoformat() if not trig_df.empty else None
        mode_tag = self._execution_mode_tag(use_live)
        quote_utc = pd.to_datetime(quote.time_msc, unit="ms", utc=True)
        trig_dt_cd = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=5))
        cd_ref_utc = (
            pd.to_datetime(trig_df.iloc[-1]["datetime"], utc=True) + trig_dt_cd
            if not trig_df.empty
            else quote_utc
        )
        approx_entry_txt: str | None = None
        try:
            approx_entry_txt = str(entry_price(side, quote))
        except Exception:
            approx_entry_txt = None
        zone_bounds: dict[str, float] = {}
        if zone is not None and hasattr(zone, "lower") and hasattr(zone, "upper"):
            try:
                zone_bounds = {
                    "zone_low": round(float(zone.lower), 5),
                    "zone_high": round(float(zone.upper), 5),
                }
            except Exception:
                zone_bounds = {}
        early_px_meta: dict[str, Any] = {
            **({"entry": approx_entry_txt} if approx_entry_txt is not None else {}),
            **zone_bounds,
        }
        if self._is_in_same_side_sl_cooldown(side, cd_ref_utc, use_live=use_live, origin_tag=origin_tag):
            sl_cd_h = float(self.config.same_side_sl_cooldown_hours or 0.0)
            self._latest_status = f"🧊 Cooldown {sl_cd_h:.0f}h sau SL {side.upper()}"
            self._journal(
                "blocked",
                {
                    "symbol": self.config.symbol,
                    "flow": self.config.flow_id,
                    "mode": mode_tag,
                    "gate": "same_side_sl_cooldown",
                    "reason": self._latest_status,
                    "side": side,
                    "bar_time": bar_iso,
                    **early_px_meta,
                },
            )
            return False
        rollover_ref_utc = (
            cd_ref_utc
            if (
                not trig_df.empty
                and abs(float((quote_utc - cd_ref_utc).total_seconds()))
                <= max(300.0, float(trig_dt_cd.total_seconds()) * 2.0)
            )
            else quote_utc
        )
        hr_u, mn_u = int(rollover_ref_utc.hour), int(rollover_ref_utc.minute)
        in_rollover = is_in_dead_rollover(hr_u, mn_u)
        if in_rollover:
            self._latest_status = "🛡️ Khóa giờ giao phiên giãn spread (04:00-07:30 VN)"
            self._journal(
                "blocked",
                {
                    "symbol": self.config.symbol,
                    "flow": self.config.flow_id,
                    "mode": mode_tag,
                    "gate": "dead_rollover",
                    "reason": self._latest_status,
                    "side": side,
                    "bar_time": bar_iso,
                    **early_px_meta,
                },
            )
            return False

        if use_live:
            news_reason = liquidity_context.check_news_blackout(self.config.symbol, quote_utc)
            if news_reason:
                self._latest_status = f"📰 Khiên Tin Đỏ: {news_reason}"
                self._journal(
                    "blocked",
                    {
                        "symbol": self.config.symbol,
                        "flow": self.config.flow_id,
                        "mode": mode_tag,
                        "gate": "news_blackout",
                        "reason": news_reason,
                        "side": side,
                        "bar_time": bar_iso,
                        **early_px_meta,
                    },
                )
                return False

        if self._latest_market_context is not None:
            ctx_dec = evaluate_flow_context_gate(
                self._latest_market_context,
                poi_kind=self.config.poi_kind,
                side=side,
                trigger_tf=self.config.trigger_tf,
            )
            if not ctx_dec.allowed:
                self._latest_status = f"🧭 Khóa ngữ cảnh ({self._latest_market_context.phase}): {ctx_dec.reason}"
                self._journal(
                    "blocked",
                    {
                        "symbol": self.config.symbol,
                        "flow": self.config.flow_id,
                        "mode": mode_tag,
                        "gate": "market_context",
                        "reason": ctx_dec.reason,
                        "side": side,
                        "bar_time": bar_iso,
                        **early_px_meta,
                    },
                )
                return False

        market_src = getattr(self.live_executor if use_live else self.service, "market_data", None)
        if market_src is not None and hasattr(market_src, "get_latest_quote"):
            try:
                fresh_q = market_src.get_latest_quote(self.config.symbol)
                if fresh_q is not None and int(getattr(fresh_q, "time_msc", 0)) >= int(quote.time_msc):
                    quote = fresh_q
            except Exception:
                pass

        entry = self._snap_target_price(entry_price(side, quote))
        sl_tp = self._compute_sl_tp(side, entry, zone, trig_df)
        if sl_tp is None:
            gate_sl = "sl_chase_filter" if "SL cấu trúc quá rộng" in (self._latest_status or "") else "sl_tp_invalid"
            self._journal(
                "blocked",
                {
                    "symbol": self.config.symbol,
                    "flow": self.config.flow_id,
                    "mode": mode_tag,
                    "gate": gate_sl,
                    "reason": self._latest_status or "SL/TP không hợp lệ",
                    "side": side,
                    "bar_time": bar_iso,
                    "entry": str(entry),
                    **zone_bounds,
                },
            )
            return False
        stop, target = sl_tp
        cand_risk = abs(entry - stop)
        if self.config.poi_kind in ("liq_breakout", "liq_flip_retest") and cand_risk > 0:
            pit_ext_walls = _get_live_pit_external_pools(self.config.symbol, cd_ref_utc, setup_df)
            wall_reason = liquidity_context.check_htf_wall_room_gate(
                self.config.symbol,
                side,
                entry,
                cand_risk,
                min_room_rr=Decimal("0.8"),
                htf_frame=setup_df,
                external_pools=pit_ext_walls,
            )
            if wall_reason:
                self._latest_status = f"🛡️ Chặn đâm sát tường HTF: {wall_reason}"
                self._journal(
                    "blocked",
                    {
                        "symbol": self.config.symbol,
                        "flow": self.config.flow_id,
                        "mode": mode_tag,
                        "gate": "htf_wall_room",
                        "reason": wall_reason,
                        "side": side,
                        "bar_time": bar_iso,
                        "entry": str(entry),
                        "stop": str(stop),
                        "tp": str(target),
                    },
                )
                return False

        if (
            cand_risk > 0
            and self.config.min_opposing_htf_ob_room_r is not None
            and self.config.min_opposing_htf_ob_room_r > 0
        ):
            ref_close_utc = cd_ref_utc
            entry_f = float(entry)
            risk_f = float(cand_risk)

            def _causal_htf(tf_key: str) -> pd.DataFrame:
                raw_h = self._latest_closed_frames.get(tf_key)
                if raw_h is None or raw_h.empty:
                    return pd.DataFrame()
                dt_h = TIMEFRAMES.get(tf_key)
                if dt_h is None or "datetime" not in raw_h.columns:
                    return raw_h
                cls_h = pd.to_datetime(raw_h["datetime"], utc=True) + dt_h
                return raw_h[cls_h <= ref_close_utc].reset_index(drop=True)

            min_ob_r = float(self.config.min_opposing_htf_ob_room_r)
            opp_side: Bias = "buy" if side == "sell" else "sell"
            for tf_ob in ("1h", "4h"):
                df_ob = _causal_htf(tf_ob)
                if len(df_ob) < 25:
                    continue
                sub_ob = df_ob.tail(61).reset_index(drop=True)
                for ob_z in find_unbroken_order_blocks(sub_ob, opp_side, left=2):
                    edge_px = float(ob_z.upper) if side == "sell" else float(ob_z.lower)
                    dist_px = (entry_f - edge_px) if side == "sell" else (edge_px - entry_f)
                    if 0.0 < dist_px < min_ob_r * risk_f:
                        room_r = dist_px / risk_f
                        ob_reason = (
                            f"OB {tf_ob.upper()} {opp_side.upper()} [{ob_z.lower:.2f}..{ob_z.upper:.2f}] "
                            f"cách {room_r:.2f}R (< {min_ob_r:.2f}R)"
                        )
                        self._latest_status = f"🛡️ Chặn sát cản {ob_reason}"
                        self._journal(
                            "blocked",
                            {
                                "symbol": self.config.symbol,
                                "flow": self.config.flow_id,
                                "mode": mode_tag,
                                "gate": "opposing_htf_ob_room",
                                "reason": ob_reason,
                                "side": side,
                                "bar_time": bar_iso,
                                "entry": str(entry),
                                "stop": str(stop),
                                "tp": str(target),
                            },
                        )
                        return False

        trig_atr_val: float | None = None
        if len(trig_df) >= 14:
            try:
                raw_atr = float(atr(trig_df, period=14).iloc[-1])
                if math.isfinite(raw_atr) and raw_atr > 0:
                    trig_atr_val = raw_atr
            except Exception:
                trig_atr_val = None

        if self.config.tp_mode == "tiered_clear_path_dol":
            if trig_atr_val is None or cand_risk <= 0:
                self._latest_status = "🛡️ Bỏ qua do ATR/Risk không hợp lệ cho Tiered DOL TP"
                self._journal(
                    "blocked",
                    {
                        "symbol": self.config.symbol,
                        "flow": self.config.flow_id,
                        "mode": mode_tag,
                        "gate": "invalid_risk_or_atr",
                        "reason": self._latest_status,
                        "side": side,
                        "bar_time": bar_iso,
                        "entry": str(entry),
                        "stop": str(stop),
                    },
                )
                return False

            def _causal_dol_tf(tf_key: str, max_tail: int = 70) -> pd.DataFrame | None:
                raw_h = self._latest_closed_frames.get(tf_key)
                if raw_h is None or raw_h.empty:
                    return None
                dt_h = TIMEFRAMES.get(tf_key)
                if dt_h is None or "datetime" not in raw_h.columns:
                    sub_df = raw_h
                else:
                    cls_h = pd.to_datetime(raw_h["datetime"], utc=True) + dt_h
                    sub_df = raw_h[cls_h <= cd_ref_utc]
                if len(sub_df) < 25:
                    return None
                return sub_df.tail(max_tail).reset_index(drop=True)

            tf_m_dol = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
            reg_atr15_dol = liquidity_context.get_symbol_regime_atr_15m(
                self.config.symbol,
                current_price=float(entry),
            )
            dyn_dol = resolve_dynamic_sl_tp_bounds(
                self.config.symbol,
                sl_min_override=self.config.sl_min_dist,
                sl_max_override=self.config.sl_max_dist,
                tp_floor_override=self.config.tp_floor,
                tp_ceiling_override=self.config.tp_ceiling,
                max_tf_scale=round(min(1.15, max(0.75, math.sqrt(tf_m_dol / 15.0))), 3),
                tp_tf_scale=round(min(1.15, max(0.55, math.sqrt(tf_m_dol / 15.0))), 3),
                regime_atr_15m=reg_atr15_dol,
                current_price=float(entry),
            )
            pit_ext_dol = _get_live_pit_external_pools(self.config.symbol, cd_ref_utc, setup_df)
            macro_dol_df = _causal_dol_tf(self.config.macro_tf, max_tail=80)
            h1_dol_df = _causal_dol_tf("1h", max_tail=70)
            h4_dol_df = _causal_dol_tf("4h", max_tail=70)
            dol_res = liquidity_context.select_tiered_clear_path_dol_target(
                symbol=self.config.symbol,
                poi_kind=self.config.poi_kind,
                side=side,
                entry=entry,
                risk=cand_risk,
                primary_rr=float(self.config.primary_rr),
                trig_df=trig_df.tail(300).reset_index(drop=True),
                setup_df=setup_df.tail(120).reset_index(drop=True) if setup_df is not None else None,
                macro_df=macro_dol_df,
                htf_1h_df=h1_dol_df,
                htf_4h_df=h4_dol_df,
                swing_left=int(self.config.swing_left),
                eqh_tolerance_atr=float(self.config.eqh_tolerance_atr),
                external_pools=pit_ext_dol,
                cur_atr=trig_atr_val,
                tp_floor_px=float(dyn_dol["tp_floor"]),
                tp_ceiling_px=float(dyn_dol["tp_ceiling"]),
                params=liquidity_context.TieredDOLParams(
                    min_effective_rr=float(self.config.min_effective_rr),
                    max_dol_rr_cap=float(self.config.max_dol_rr_cap),
                    outward_extra_rr=float(self.config.outward_extra_rr),
                    dol_front_run_atr=float(self.config.dol_front_run_atr),
                    wall_front_pad_atr=float(self.config.wall_front_pad_atr),
                    inward_min_score=float(self.config.inward_min_score),
                    outward_min_score=float(self.config.outward_min_score),
                    hard_wall_min_rr=float(self.config.hard_wall_min_rr),
                    block_on_4h_ob_wall=bool(self.config.block_on_4h_ob_wall),
                ),
            )
            if dol_res.target is None or dol_res.rejected_gate is not None:
                rej_gate = dol_res.rejected_gate or "dol_tp_rejected"
                self._latest_status = f"🛡️ Cổng DOL TP/R:R chặn lệnh ({rej_gate})"
                self._journal(
                    "blocked",
                    {
                        "symbol": self.config.symbol,
                        "flow": self.config.flow_id,
                        "mode": mode_tag,
                        "gate": rej_gate,
                        "reason": self._latest_status,
                        "side": side,
                        "bar_time": bar_iso,
                        "entry": str(entry),
                        "stop": str(stop),
                        **zone_bounds,
                    },
                )
                return False
            target = self._snap_target_price(dol_res.target)
        elif adjust_tp_barriers and trig_atr_val is not None:
            try:
                cand_risk = abs(entry - stop)
                if cand_risk > 0:
                    pit_ext_tp = _get_live_pit_external_pools(self.config.symbol, cd_ref_utc, setup_df)
                    target = liquidity_context.adjust_tp_for_htf_barriers(
                        self.config.symbol,
                        side,
                        entry,
                        target,
                        trig_atr_val,
                        min_reward=cand_risk * Decimal("1.2"),
                        htf_frame=setup_df,
                        external_pools=pit_ext_tp,
                    )
                    raw_spec_tp = CENT_SYMBOL_SPECS.get(self.config.symbol)
                    if raw_spec_tp is None:
                        sym_u_tp = self.config.symbol.strip().upper()
                        raw_spec_tp = next((v for k, v in CENT_SYMBOL_SPECS.items() if k.upper() == sym_u_tp), None)
                    if raw_spec_tp is not None:
                        tick_sz_tp = Decimal(str(raw_spec_tp["trade_tick_size"]))
                        if tick_sz_tp > 0:
                            target = ((target / tick_sz_tp).quantize(Decimal("1")) * tick_sz_tp).quantize(tick_sz_tp)
            except Exception as exc:
                logger.debug("[%s] adjust_tp_for_htf_barriers error: %s", self.config.flow_id, exc)

        from .smc_risk import check_max_spread_gate, resolve_effective_trade_risk_fraction

        spread_reason = check_max_spread_gate(
            self.config.symbol,
            quote.bid,
            quote.ask,
            abs(entry - stop),
        )
        if spread_reason:
            self._latest_status = f"🛡️ Chặn giãn Spread: {spread_reason}"
            self._journal(
                "blocked",
                {
                    "symbol": self.config.symbol,
                    "flow": self.config.flow_id,
                    "mode": mode_tag,
                    "gate": "max_spread",
                    "reason": spread_reason,
                    "side": side,
                    "bar_time": bar_iso,
                    "entry": str(entry),
                    "stop": str(stop),
                    "tp": str(target),
                },
            )
            return False

        eff_risk_frac, thin_risk_note = resolve_effective_trade_risk_fraction(
            self.config.symbol,
            quote_utc,
        )

        self._journal(
            "signal",
            {
                "symbol": self.config.symbol,
                "flow": self.config.flow_id,
                "mode": mode_tag,
                "side": side,
                "bar_time": bar_iso,
                "entry": entry,
                "stop": stop,
                "target": target,
                "sl_dist": abs(entry - stop),
                "atr": trig_atr_val,
                "zone_kind": zone.kind,
                "zone_lower": zone.lower,
                "zone_upper": zone.upper,
                "risk_fraction": float(eff_risk_frac),
                "thin_liquidity_note": thin_risk_note,
                "params": {
                    "trigger_tf": self.config.trigger_tf,
                    "setup_tf": self.config.setup_tf,
                    "macro_tf": self.config.macro_tf,
                    "poi_kind": self.config.poi_kind,
                    "displacement_mult": self.config.displacement_mult,
                    "buffer_atr_mult": self.config.buffer_atr_mult,
                    "swing_left": self.config.swing_left,
                    "primary_rr": self.config.primary_rr,
                },
            },
        )

        try:
            if use_live:
                if thin_risk_note is not None:
                    try:
                        pos = self.live_executor.open_position_with_risk(
                            self.config.symbol, side, stop, target, origin=origin_tag, risk_fraction=eff_risk_frac
                        )
                    except TypeError:
                        pos = self.live_executor.open_position_with_risk(
                            self.config.symbol, side, stop, target, origin=origin_tag
                        )
                else:
                    pos = self.live_executor.open_position_with_risk(
                        self.config.symbol, side, stop, target, origin=origin_tag
                    )
                self._last_error = None
                self._latest_status = f"🚀 [LIVE MT5] Đã khớp {pos.side.upper()} @ {pos.entry_price} (SL={pos.stop_loss}, TP={pos.take_profit})"
                logger.info(
                    "🚀 [%s LIVE MT5] Mở lệnh THẬT %s %s (%s %s/%s/%s): Entry=%s, SL=%s, TP=%s",
                    self.config.flow_id, pos.side.upper(), pos.symbol, self.config.poi_kind,
                    self.config.trigger_tf, self.config.setup_tf, self.config.macro_tf,
                    pos.entry_price, pos.stop_loss, pos.take_profit,
                )
            else:
                now_ref_msc = int(quote.time_msc) if getattr(quote, "time_msc", 0) else int(time.time() * 1000)
                self._enforce_paper_flow_daily_stop(
                    ref_msc=now_ref_msc,
                    quote=quote,
                    origin_tag=origin_tag,
                )
                if thin_risk_note is not None:
                    try:
                        pos = self.service.open_position_with_risk(
                            self.config.symbol, side, stop, target, origin=origin_tag, risk_fraction=eff_risk_frac
                        )
                    except TypeError:
                        try:
                            pos = self.service.open_position_with_risk(
                                self.config.symbol, side, stop, target, origin=origin_tag
                            )
                        except TypeError:
                            pos = self.service.open_position_with_risk(self.config.symbol, side, stop, target)
                else:
                    try:
                        pos = self.service.open_position_with_risk(
                            self.config.symbol, side, stop, target, origin=origin_tag
                        )
                    except TypeError:
                        pos = self.service.open_position_with_risk(self.config.symbol, side, stop, target)
                self._last_error = None
                self._latest_status = f"✅ Đã khớp {pos.side.upper()} @ {pos.entry_price} (SL={pos.stop_loss}, TP={pos.take_profit})"
                logger.info(
                    "🧪 [%s PAPER] Mở lệnh %s %s (%s %s/%s/%s): Entry=%s, SL=%s, TP=%s",
                    self.config.flow_id, pos.side.upper(), pos.symbol, self.config.poi_kind,
                    self.config.trigger_tf, self.config.setup_tf, self.config.macro_tf,
                    pos.entry_price, pos.stop_loss, pos.take_profit,
                )
            self._journal(
                "filled",
                {
                    "symbol": self.config.symbol,
                    "position_id": pos.position_id,
                    "flow": self.config.flow_id,
                    "mode": mode_tag,
                    "side": pos.side,
                    "entry_price": pos.entry_price,
                    "stop_loss": pos.stop_loss,
                    "take_profit": pos.take_profit,
                },
            )
            self._notify_boss_entry(
                pos=pos,
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                zone=zone,
                use_live=use_live,
                origin_tag=origin_tag,
            )
            return True
        except Exception as exc:
            self._last_error = str(exc)
            self._latest_status = f"⚠️ Không mở được lệnh: {exc}"
            self._journal(
                "blocked",
                {
                    "symbol": self.config.symbol,
                    "flow": self.config.flow_id,
                    "mode": mode_tag,
                    "gate": self._classify_order_error_gate(str(exc)),
                    "reason": str(exc),
                    "side": side,
                    "bar_time": bar_iso,
                },
            )
            return False

    def snapshot(self, shared_live_ctx: dict[str, Any] | None = None) -> dict[str, Any]:
        use_live = bool(self.config.live_mode and self.live_executor is not None)
        origin_tag = f"auto_{self.config.flow_id.lower()}"
        if use_live:
            if shared_live_ctx is not None:
                account = shared_live_ctx.get("account") or resolve_live_account(self.live_executor)
                origins_map: dict[str, str] = shared_live_ctx["origins_map"]
                open_pos_rows = [
                    p for p in shared_live_ctx["all_open"]
                    if (p.get("origin") or origins_map.get(str(p.get("position_id", "")))) == origin_tag
                ]
                history = [
                    t for t in shared_live_ctx["all_hist"]
                    if origins_map.get(t.position.position_id) == origin_tag
                ][:30]
            else:
                live_store = getattr(self.live_executor, "store", None)
                account = resolve_live_account(self.live_executor)
                try:
                    all_open = self.live_executor.open_positions()
                except Exception:
                    all_open = []
                all_hist = live_store.get_history(limit=100) if live_store is not None else []
                origins_map = (
                    live_store.get_position_origins_bulk(
                        [str(p.get("position_id", "")) for p in all_open]
                        + [t.position.position_id for t in all_hist]
                    )
                    if live_store is not None and hasattr(live_store, "get_position_origins_bulk")
                    else {}
                )
                open_pos_rows = [
                    p for p in all_open
                    if (p.get("origin") or origins_map.get(str(p.get("position_id", "")))) == origin_tag
                ]
                history = [
                    t for t in all_hist
                    if origins_map.get(t.position.position_id) == origin_tag
                ][:30]
        else:
            acct = self.store.get_account()
            acct_bal = float(acct.balance)
            equity_val = acct_bal
            try:
                equity_val = float(self.service.account_summary().equity)
            except Exception:
                pass
            account = {"ok": True, "error": None, "balance": acct_bal, "equity": equity_val, "currency": None}
            try:
                open_pos_rows = self.service.open_positions()
            except Exception:
                open_pos_rows = [
                    {
                        "position_id": p.position_id,
                        "symbol": p.symbol,
                        "side": p.side,
                        "volume": str(p.volume),
                        "entry_price": str(p.entry_price),
                        "stop_loss": str(p.stop_loss),
                        "take_profit": str(p.take_profit),
                        "unrealized_pnl": None,
                    }
                    for p in self.store.get_open_positions()
                ]
            history = self.store.get_history(limit=30)
        close_notes_map: dict[str, dict[str, Any]] = {}
        active_hist_store = (
            getattr(self.live_executor, "store", None)
            if (use_live and self.live_executor is not None)
            else self.store
        )
        if use_live and shared_live_ctx is not None and isinstance(shared_live_ctx.get("close_notes_map"), dict):
            close_notes_map = shared_live_ctx["close_notes_map"]
        elif history and active_hist_store is not None and hasattr(active_hist_store, "get_close_notes_bulk"):
            try:
                cand_notes = active_hist_store.get_close_notes_bulk([t.position.position_id for t in history])
                if isinstance(cand_notes, dict):
                    close_notes_map = cand_notes
            except Exception:
                close_notes_map = {}
        wins = sum(1 for t in history if t.realized_pnl > 0)
        losses = sum(1 for t in history if t.realized_pnl < 0)
        realized = sum((float(t.realized_pnl) for t in history), 0.0)
        reg_vol = liquidity_context.get_symbol_regime_volatility(self.config.symbol)
        tf_m_snap = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
        dyn_snap = resolve_dynamic_sl_tp_bounds(
            self.config.symbol,
            sl_min_override=self.config.sl_min_dist,
            sl_max_override=self.config.sl_max_dist,
            tp_floor_override=self.config.tp_floor,
            tp_ceiling_override=self.config.tp_ceiling,
            max_tf_scale=round(min(1.15, max(0.75, math.sqrt(tf_m_snap / 15.0))), 3),
            tp_tf_scale=round(min(1.15, max(0.55, math.sqrt(tf_m_snap / 15.0))), 3),
            regime_atr_15m=reg_vol.get("atr_15m_med"),
            current_price=reg_vol.get("last_price"),
        )
        acct_bal_val = account.get("balance")
        equity_out = account.get("equity")
        mode_info = compute_effective_mode(
            enabled=bool(self.config.enabled),
            requested_live=bool(self.config.live_mode),
            live_ready=bool(use_live),
            blocked_reason=(
                f"Không đọc được tài khoản MT5: {account.get('error')}"
                if (use_live and not account.get("ok", False))
                else None
            ),
        )
        return {
            **asdict(self.config),
            "allow_double_sweep": bool(self.config.allow_double_sweep),
            "session_window_label": self._allowed_session_text(),
            "live_mode": bool(self.config.live_mode),
            "live_available": bool(self.live_executor is not None and (account.get("ok", False) if use_live else True)),
            "constants": {
                "effective_buffer_cap_atr": float(
                    self.config.buffer_cap_atr
                    if self.config.buffer_cap_atr is not None
                    else EFFECTIVE_BUFFER_CAP_ATR
                ),
                "trade_risk_pct": float(risk_profiles.TRADE_RISK_FRACTION * Decimal("100")),
                "max_open_per_flow": int(risk_profiles.MAX_OPEN_PER_FLOW),
                "break_even_trigger_r": float(risk_profiles.BE_TRIGGER_RR),
                "regime_scale": round(float(dyn_snap["regime_scale"]), 4),
                "regime_atr_15m_med": reg_vol.get("atr_15m_med"),
                "sl_abs_min_dist": round(
                    float(
                        dyn_snap["sl_min_override"]
                        if dyn_snap["sl_min_override"] is not None
                        else dyn_snap["abs_min_dist"]
                    ),
                    5,
                ),
                "sl_min_dist": round(
                    float(
                        dyn_snap["sl_min_override"]
                        if dyn_snap["sl_min_override"] is not None
                        else dyn_snap["min_dist"]
                    ),
                    5,
                ),
                "sl_max_dist": round(float(dyn_snap["sl_max_dist"]), 5),
                "tp_floor": round(float(dyn_snap["tp_floor"]), 5),
                "tp_ceiling": round(float(dyn_snap["tp_ceiling"]), 5),
                "max_sl_atr": float(
                    self.config.max_sl_atr
                    if self.config.max_sl_atr is not None
                    else (MAX_SL_ATR_L2 if self.config.poi_kind in ("sfp_sweep", "key_liquidity_sfp", "swing_sweep_div") else MAX_SL_ATR_L1)
                ),
                "max_sl_chase_atr": float(
                    self.config.max_sl_chase_atr
                    if self.config.max_sl_chase_atr is not None
                    else (MAX_SL_CHASE_ATR_L2 if self.config.poi_kind in ("sfp_sweep", "key_liquidity_sfp", "swing_sweep_div") else MAX_SL_CHASE_ATR_L1)
                ),
                "us_session_hours_utc": f"{US_SESSION_HOURS_UTC[0]:02d}:00-{US_SESSION_HOURS_UTC[1]:02d}:00 UTC",
                "london_ny_session_utc": self._allowed_session_text(),
                "us_session_max_sl_mult": float(US_SESSION_MAX_SL_MULT),
                "dead_rollover_utc": f"{DEAD_ROLLOVER_START_HOUR_UTC:02d}:00-{DEAD_ROLLOVER_END_HOUR_UTC:02d}:{DEAD_ROLLOVER_END_MINUTE_UTC:02d} UTC",
                "antitrap_shield": bool(self.config.poi_kind == "smc_poi_stack"),
                "news_blackout": bool(use_live),
            },
            "bias": self._bias,
            "macro_bias": self._bias,
            "setup_bias": self._setup_bias,
            "trigger_bias": self._trigger_bias,
            "market_context": (
                {
                    "phase": self._latest_market_context.phase,
                    "origin_price": self._latest_market_context.origin.origin_price,
                    "leg_count": self._latest_market_context.origin.leg_count,
                    "dist_from_origin_atr": self._latest_market_context.origin.dist_from_origin_atr,
                    "ema21_stretch_atr": self._latest_market_context.ema21_stretch_atr,
                    "largest_box_tf": (
                        self._latest_market_context.accumulation.largest_box.tf
                        if self._latest_market_context.accumulation.largest_box
                        else None
                    ),
                    "largest_box_status": (
                        self._latest_market_context.accumulation.largest_box.status
                        if self._latest_market_context.accumulation.largest_box
                        else None
                    ),
                }
                if self._latest_market_context is not None
                else None
            ),
            "status": (
                f"⛔ BLOCKED: {mode_info['reason']}"
                if mode_info["effective_mode"] == BLOCKED
                else self._latest_status
            ),
            "last_error": self._last_error,
            "balance": None if acct_bal_val is None else round(float(acct_bal_val), 2),
            "equity": None if equity_out is None else round(float(equity_out), 2),
            "account_source": "mt5_live" if use_live else "paper",
            "account_ok": bool(account.get("ok", False)),
            "account_error": account.get("error"),
            "account_currency": (
                account.get("currency")
                if use_live
                else str(getattr(self.service, "account_currency", "USC") or "USC").strip().upper()
            ),
            "execution_mode": mode_info["requested_mode"],
            "effective_mode": mode_info["effective_mode"],
            "effective_reason": mode_info["reason"],
            "open_count": len(open_pos_rows),
            "closed_count": len(history),
            "wins": wins,
            "losses": losses,
            "realized_pnl": round(realized, 2),
            "open_positions": open_pos_rows,
            "history": [
                {
                    "position_id": t.position.position_id,
                    "symbol": t.position.symbol,
                    "side": t.position.side,
                    "entry_price": str(t.position.entry_price),
                    "exit_price": str(t.position.exit_price) if hasattr(t.position, "exit_price") else str(t.exit_price),
                    "reason": t.reason,
                    "close_note": (close_notes_map.get(str(t.position.position_id)) or {}).get("close_note") or None,
                    "close_source": (close_notes_map.get(str(t.position.position_id)) or {}).get("close_source") or None,
                    "close_reason_code": (close_notes_map.get(str(t.position.position_id)) or {}).get("close_reason_code") or None,
                    "ai_close_score": (close_notes_map.get(str(t.position.position_id)) or {}).get("ai_score"),
                    "realized_pnl": float(t.realized_pnl),
                    "opened_at_msc": int(getattr(t.position, "opened_at_msc", 0) or 0),
                    "closed_at_msc": int(getattr(t, "closed_at_msc", 0) or 0),
                }
                for t in history
            ],
        }


class ExperimentalFlowManager:
    def __init__(
        self,
        market_data: MT5MarketDataService,
        settings: Settings,
        config_path: Path | None = None,
        btc_config_path: Path | None = None,
        live_executor: Any | None = None,
        journal_path: Path | str | None = None,
        config_store: PaperStore | None = None,
        extra_config_path: Path | None = None,
        boss_flow: Any | None = None,
        shared_paper_registry: dict[str, tuple[PaperStore, PaperTradingService]] | None = None,
    ) -> None:
        self.market_data = market_data
        self.settings = settings
        self.boss_flow = boss_flow
        self._shared_paper_registry: dict[str, tuple[PaperStore, PaperTradingService]] = (
            shared_paper_registry if shared_paper_registry is not None else {}
        )
        self._single_custom_config = config_path is not None and btc_config_path is None
        self.config_path = config_path or FLOWS_SEED_CONFIG_PATH
        self.btc_config_path = btc_config_path or FLOWS_SEED_CONFIG_PATH
        self.extra_config_path = extra_config_path or (self.config_path.parent / "extra_flows_config.json")
        self._use_db_config: bool = (config_store is not None) or (config_path is None and btc_config_path is None)
        self.config_store: PaperStore | None = (
            config_store
            if config_store is not None
            else (PaperStore(Path(settings.paper_db_path)) if self._use_db_config else None)
        )
        self.live_executor = live_executor
        if journal_path is not None:
            self.journal_path: Path | str | None = journal_path
        elif (
            config_path is not None and config_path.resolve() != FLOWS_SEED_CONFIG_PATH.resolve()
        ) or (
            btc_config_path is not None and btc_config_path.resolve() != FLOWS_SEED_CONFIG_PATH.resolve()
        ):
            base_dir = config_path.parent if config_path is not None else btc_config_path.parent
            self.journal_path = base_dir / "live_journal.jsonl"
        else:
            self.journal_path = None
        self._last_config_mtime: tuple[float, float, float] = (-1.0, -1.0, -1.0)
        self._last_db_version: tuple[int, int] = (0, 0)
        self._init_db_error: str | None = None
        self.runners: dict[str, ExperimentalFlowRunner] = {}

        if self._use_db_config and self.config_store is not None:
            try:
                self.config_store.initialize()
                db_overrides = self.config_store.get_experimental_flow_configs()
                missing_bases = [b for b in DEFAULT_EXPERIMENTAL_FLOWS if b.flow_id not in db_overrides]
                if missing_bases:
                    legacy_ov = _load_legacy_json_flow_overrides(
                        config_paths=(self.config_path, self.btc_config_path, self.extra_config_path)
                    )
                    seed_payload: dict[str, dict[str, Any]] = {}
                    for b in missing_bases:
                        merged_b = _merge_flow_config(b, legacy_ov.get(b.flow_id))
                        if b.poi_kind in ("smc_poi_stack", "key_liquidity_sfp"):
                            auto_row = (
                                self.config_store.get_auto_state(b.symbol)
                                if self.config_store.has_symbol_auto_state(b.symbol)
                                else None
                            )
                            if auto_row is not None:
                                if b.poi_kind == "smc_poi_stack":
                                    l1_on = bool(auto_row.enabled) and str(getattr(auto_row, "strategy_mode", "") or "").lower() != "paused"
                                    l1_live = (
                                        bool(auto_row.l1_live_mode)
                                        if getattr(auto_row, "l1_live_mode", None) is not None
                                        else merged_b.live_mode
                                    )
                                    merged_b = replace(
                                        merged_b,
                                        enabled=l1_on,
                                        live_mode=l1_live,
                                        trigger_tf=auto_row.trigger_tf or merged_b.trigger_tf,
                                        setup_tf=auto_row.setup_tf or merged_b.setup_tf,
                                        macro_tf=auto_row.macro_tf or merged_b.macro_tf,
                                    )
                                else:
                                    merged_b = replace(
                                        merged_b,
                                        enabled=(
                                            bool(auto_row.l2_enabled)
                                            if auto_row.l2_enabled is not None
                                            else merged_b.enabled
                                        ),
                                        live_mode=(
                                            bool(auto_row.l2_live_mode)
                                            if auto_row.l2_live_mode is not None
                                            else merged_b.live_mode
                                        ),
                                        trigger_tf=auto_row.l2_trigger_tf or merged_b.trigger_tf,
                                        setup_tf=auto_row.l2_setup_tf or merged_b.setup_tf,
                                        macro_tf=auto_row.l2_macro_tf or merged_b.macro_tf,
                                    )
                        seed_payload[b.flow_id] = asdict(merged_b)
                    self.config_store.save_all_experimental_flow_configs(seed_payload)
                    db_overrides = self.config_store.get_experimental_flow_configs()
                overrides = db_overrides
                self._last_db_version = self.config_store.get_experimental_flow_configs_version()
            except sqlite3.Error as db_exc:
                self._init_db_error = f"sqlite_config_init_error: {db_exc}"
                logger.error("[CONFIG DEGRADED] Không đọc/ghi được SQLite cấu hình luồng (%s); fallback seed JSON.", db_exc)
                self._last_config_mtime = self._current_mtimes()
                overrides = self._load_overrides()
        else:
            self._last_config_mtime = self._current_mtimes()
            overrides = self._load_overrides()

        from .effective_config import EffectiveConfigSnapshot, resolve_effective_config_snapshot

        snap = resolve_effective_config_snapshot(
            db_path=self.config_store.db_path if self.config_store is not None else None,
            root_dir=ROOT_DIR,
            config_paths=(self.config_path, self.btc_config_path, self.extra_config_path),
        )
        if self._init_db_error and not snap.degraded:
            snap = EffectiveConfigSnapshot(
                flows=snap.flows,
                config_hash=snap.config_hash,
                degraded_reasons=(self._init_db_error,),
                schema_version=snap.schema_version,
            )
        self.effective_config_snapshot = snap

        for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
            merged = _merge_flow_config(base_cfg, overrides.get(base_cfg.flow_id))
            self.runners[merged.flow_id] = ExperimentalFlowRunner(
                merged,
                market_data,
                settings,
                live_executor=live_executor,
                journal_path=self.journal_path,
                boss_flow=self.boss_flow,
                shared_paper_registry=self._shared_paper_registry,
            )

    def _current_mtimes(self) -> tuple[float, float, float]:
        m1 = os.path.getmtime(self.config_path) if self.config_path.exists() else -1.0
        if self._single_custom_config:
            return (m1, -1.0, -1.0)
        m2 = os.path.getmtime(self.btc_config_path) if self.btc_config_path.exists() else -1.0
        m3 = os.path.getmtime(self.extra_config_path) if self.extra_config_path.exists() else -1.0
        return (m1, m2, m3)

    async def recover_all(self) -> None:
        for runner in self.runners.values():
            await runner.recover()

    def process_tick(self, quote: Quote, *, seen_service_ids: set[int] | None = None) -> None:
        for runner in self.runners.values():
            try:
                if seen_service_ids is None:
                    runner.process_tick(quote)
                else:
                    runner.process_tick(quote, seen_service_ids=seen_service_ids)
            except Exception as exc:
                err_txt = f"{type(exc).__name__}: {exc}"
                runner._last_error = err_txt
                runner._latest_status = f"⚠️ Lỗi xử lý tick: {err_txt}"
                _log_warn_throttled(
                    f"runner_tick_{runner.config.flow_id}",
                    "[FLOW TICK ERROR] Luồng %s (%s) gặp lỗi khi xử lý tick: %s",
                    runner.config.flow_id,
                    runner.config.symbol,
                    err_txt,
                )

    def warm_up(self, symbol: str, closed_frames: dict[str, pd.DataFrame]) -> None:
        for runner in self.runners.values():
            runner.warm_up(symbol, closed_frames)

    def close_position(
        self,
        flow_id: str,
        position_id: str,
        *,
        close_note: str | None = None,
        close_meta: dict[str, Any] | None = None,
    ) -> Any:
        fid = flow_id.strip().upper()
        if fid not in self.runners:
            raise ValueError(f"Không tìm thấy luồng thử nghiệm {fid!r}.")
        runner = self.runners[fid]
        if runner.config.live_mode and runner.live_executor is not None:
            pid_str = str(position_id).strip()
            expected_origin = f"auto_{fid.lower()}"
            allowed_origins = {expected_origin}
            try:
                from .configs import core_slot_flow_id, core_slot_matching_origins

                if core_slot_flow_id(runner.config.symbol, 1).upper() == fid:
                    allowed_origins.update(core_slot_matching_origins(runner.config.symbol, 1))
                elif core_slot_flow_id(runner.config.symbol, 2).upper() == fid:
                    allowed_origins.update(core_slot_matching_origins(runner.config.symbol, 2))
            except Exception:
                pass
            all_open = (
                list(runner.live_executor.open_positions() or [])
                if hasattr(runner.live_executor, "open_positions")
                else []
            )
            matched: Any = None
            for p in all_open:
                p_id = str(p.get("position_id", "") if isinstance(p, dict) else getattr(p, "position_id", "")).strip()
                if p_id == pid_str:
                    matched = p
                    break
            if matched is None:
                raise LookupError(f"{fid}: Không tìm thấy vị thế Live đang mở #{pid_str}.")
            pos_sym = str(matched.get("symbol", "") if isinstance(matched, dict) else getattr(matched, "symbol", "")).strip()
            pos_origin = matched.get("origin") if isinstance(matched, dict) else getattr(matched, "origin", None)
            live_store = getattr(runner.live_executor, "store", None)
            if not pos_origin and live_store is not None and hasattr(live_store, "get_position_origin"):
                try:
                    pos_origin = live_store.get_position_origin(pid_str)
                except Exception:
                    pos_origin = None
            if pos_sym.casefold() != runner.config.symbol.strip().casefold() or pos_origin not in allowed_origins:
                raise PermissionError(
                    f"{fid}: Từ chối đóng vị thế #{pid_str} (symbol={pos_sym}, origin={pos_origin!r}) "
                    f"— chỉ được đóng lệnh của {runner.config.symbol} ({expected_origin})."
                )
            if close_note is not None or close_meta is not None:
                try:
                    return runner.live_executor.close_position(
                        position_id,
                        close_note=close_note,
                        close_meta=close_meta,
                    )
                except TypeError:
                    return runner.live_executor.close_position(position_id)
            return runner.live_executor.close_position(position_id)
        if close_note is not None or close_meta is not None:
            try:
                return runner.service.close_position(
                    position_id,
                    close_note=close_note,
                    close_meta=close_meta,
                )
            except TypeError:
                return runner.service.close_position(position_id)
        return runner.service.close_position(position_id)

    def _resolve_frame_for_boss_trigger(
        self,
        runner: ExperimentalFlowRunner,
        tf: str,
        as_of_ts: pd.Timestamp,
        *,
        auto_manager: Any | None = None,
    ) -> pd.DataFrame:
        from .boss_flow import _filter_closed_df, _frame_matches_tf_step, _resolve_tf_delta

        symbol = runner.config.symbol
        sym_cf = symbol.strip().casefold()
        target_delta = _resolve_tf_delta(tf)
        raw_tf = (tf or "").strip()
        low_tf = raw_tf.lower()

        def _tf_matches(cand_key: Any) -> bool:
            k_str = str(cand_key or "").strip()
            if not k_str or target_delta is None:
                return False
            if (k_str == "1M") != (raw_tf == "1M"):
                if k_str in ("1M", "1m", "1min") and raw_tf in ("1M", "1m", "1min"):
                    return False
            return _resolve_tf_delta(k_str) == target_delta

        def _collect_from_map(fmap: Any) -> None:
            if not isinstance(fmap, dict):
                return
            for k_tf, df_cand in fmap.items():
                if _tf_matches(k_tf) and isinstance(df_cand, pd.DataFrame) and not df_cand.empty:
                    candidates.append(df_cand)

        candidates: list[pd.DataFrame] = []
        _collect_from_map(runner._latest_closed_frames)

        for sib in self.runners.values():
            if sib is runner or sib.config.symbol.strip().casefold() != sym_cf:
                continue
            _collect_from_map(sib._latest_closed_frames)

        if auto_manager is not None and hasattr(auto_manager, "get_engine"):
            try:
                eng = auto_manager.get_engine(symbol)
                _collect_from_map(getattr(eng, "_frames", None) if eng is not None else None)
            except Exception:
                pass

        best_df: pd.DataFrame | None = None
        best_close_ts: pd.Timestamp | None = None
        for cand in candidates:
            closed = _filter_closed_df(cand, tf, as_of_ts)
            if closed.empty or not _frame_matches_tf_step(closed, target_delta):
                continue
            last_close = pd.Timestamp(closed.iloc[-1]["_close_utc"])
            if best_close_ts is None or last_close > best_close_ts:
                best_close_ts = last_close
                best_df = cand

        if best_df is not None:
            return best_df

        fetch_sync = getattr(self.market_data, "fetch_rates_sync", None)
        if callable(fetch_sync) and bool(getattr(self.market_data, "connected", False)):
            try:
                fetch_tf = "1min" if raw_tf == "1m" else raw_tf
                fetched = fetch_sync(symbol, fetch_tf, count=300)
                if isinstance(fetched, pd.DataFrame) and not fetched.empty:
                    closed_f = _filter_closed_df(fetched, tf, as_of_ts)
                    if not closed_f.empty and _frame_matches_tf_step(closed_f, target_delta):
                        return fetched
            except Exception:
                pass

        ohlcv_dir = getattr(self.settings, "ohlcv_dir", None) if self.settings is not None else None
        if ohlcv_dir:
            try:
                from .ohlcv_store import ParquetOHLCVStore

                store_p = ParquetOHLCVStore(ohlcv_dir)
                disk_tfs: list[str] = []
                if raw_tf == "1M":
                    disk_tfs.append("1M")
                elif low_tf in ("1m", "1min"):
                    disk_tfs.append("1min")
                else:
                    if low_tf.endswith("m") and low_tf[:-1].isdigit():
                        disk_tfs.append(f"{low_tf[:-1]}min")
                    disk_tfs.append(raw_tf)
                    if low_tf.endswith("min") and low_tf[:-3].isdigit():
                        m_short = f"{low_tf[:-3]}m"
                        if m_short not in disk_tfs:
                            disk_tfs.append(m_short)
                for disk_tf in disk_tfs:
                    stored = store_p.load_frame(disk_tf, symbol)
                    if isinstance(stored, pd.DataFrame) and not stored.empty:
                        trimmed = stored.tail(300).reset_index(drop=True)
                        closed_d = _filter_closed_df(trimmed, tf, as_of_ts)
                        if not closed_d.empty and _frame_matches_tf_step(closed_d, target_delta):
                            return trimmed
            except Exception:
                pass

        return pd.DataFrame()

    def trigger_boss_manual(
        self,
        flow_id: str,
        *,
        auto_manager: Any | None = None,
    ) -> dict[str, Any]:
        from .boss_flow import _to_utc_timestamp, build_signal_review_payload

        fid = flow_id.strip().upper()
        if fid not in self.runners:
            raise LookupError(f"Không tìm thấy luồng thử nghiệm {fid!r}.")
        runner = self.runners[fid]
        boss = runner.boss_flow if runner.boss_flow is not None else self.boss_flow
        if boss is None:
            raise RuntimeError("Luồng Boss chưa được khởi tạo trên server.")

        is_on_fn = getattr(boss, "is_enabled", None)
        boss_enabled = (
            bool(is_on_fn())
            if callable(is_on_fn)
            else bool(boss.status(limit=1).get("enabled", True))
            if hasattr(boss, "status")
            else True
        )
        if not boss_enabled:
            raise ValueError("Luồng Boss đang TẮT. Hãy bật Luồng Boss trước khi kích hoạt thủ công.")

        qsize_fn = getattr(boss, "queue_size", None)
        find_inflight_fn = getattr(boss, "find_inflight_job", None)
        if callable(find_inflight_fn):
            existing_job = find_inflight_fn(fid, trigger_source="manual")
            if isinstance(existing_job, dict):
                return {
                    "status": "already_inflight",
                    "inflight_state": str(existing_job.get("state") or "queued"),
                    "flow_id": fid,
                    "boss_trigger_id": str(existing_job.get("flow_id") or f"MANUAL({fid})"),
                    "signal_id": str(existing_job.get("signal_id") or ""),
                    "symbol": runner.config.symbol,
                    "mode": str(existing_job.get("mode") or ("live" if runner.config.live_mode else "paper")),
                    "timeframes": {
                        "ltf": runner.config.trigger_tf,
                        "mtf": runner.config.setup_tf,
                        "htf": runner.config.macro_tf,
                    },
                    "job": existing_job,
                    "queue_size": int(qsize_fn()) if callable(qsize_fn) else None,
                }

        symbol = runner.config.symbol
        quote: Any | None = None
        get_q = getattr(self.market_data, "get_latest_quote", None)
        if callable(get_q):
            try:
                quote = get_q(symbol)
            except Exception:
                quote = None
        if quote is None and hasattr(runner, "service"):
            svc_quotes = getattr(runner.service, "_quotes", None)
            if isinstance(svc_quotes, dict):
                quote = svc_quotes.get(symbol) or svc_quotes.get(symbol.strip().casefold())
        if quote is None:
            raise RuntimeError(
                f"{fid} ({symbol}): Chưa có giá bid/ask hiện tại (MT5 chưa kết nối hoặc chưa có tick)."
            )
        try:
            bid_f = float(quote.bid)
            ask_f = float(quote.ask)
        except Exception as exc:
            raise RuntimeError(f"{fid} ({symbol}): Giá bid/ask hiện tại không hợp lệ.") from exc
        if not (math.isfinite(bid_f) and math.isfinite(ask_f) and bid_f > 0 and ask_f > 0):
            raise RuntimeError(f"{fid} ({symbol}): Giá bid/ask hiện tại không hợp lệ.")

        q_msc = getattr(quote, "time_msc", None)
        as_of_msc = (
            int(q_msc)
            if isinstance(q_msc, (int, float)) and int(q_msc) > 0
            else int(datetime.now(timezone.utc).timestamp() * 1000)
        )
        as_of_ts = _to_utc_timestamp(as_of_msc)

        htf_tf = runner.config.macro_tf
        mtf_tf = runner.config.setup_tf
        ltf_tf = runner.config.trigger_tf
        htf_df = self._resolve_frame_for_boss_trigger(runner, htf_tf, as_of_ts, auto_manager=auto_manager)
        mtf_df = self._resolve_frame_for_boss_trigger(runner, mtf_tf, as_of_ts, auto_manager=auto_manager)
        ltf_df = self._resolve_frame_for_boss_trigger(runner, ltf_tf, as_of_ts, auto_manager=auto_manager)

        sig_id = f"MANUAL:{fid}:{as_of_msc}"
        aux_fn = getattr(boss, "resolve_runtime_aux_context", None)
        aux_kwargs: dict[str, Any] = {}
        if callable(aux_fn):
            try:
                loaded_aux = aux_fn(
                    symbol,
                    ltf_tf=ltf_tf,
                    mtf_tf=mtf_tf,
                    as_of=as_of_msc,
                )
                if isinstance(loaded_aux, dict):
                    aux_kwargs = loaded_aux
            except Exception as aux_exc:
                logger.warning(
                    "⚠️ [%s] Lỗi nạp ngữ cảnh phụ trợ cho Boss (tiếp tục gửi payload cơ bản): %s",
                    fid,
                    aux_exc,
                )
        cur_micro = aux_kwargs.get("micro_df")
        if not isinstance(cur_micro, pd.DataFrame) or cur_micro.empty:
            from .boss_flow import resolve_micro_tf

            m_tf = aux_kwargs.get("micro_tf") or resolve_micro_tf(ltf_tf)
            if m_tf:
                m_df = self._resolve_frame_for_boss_trigger(runner, m_tf, as_of_ts, auto_manager=auto_manager)
                if not m_df.empty:
                    aux_kwargs["micro_tf"] = m_tf
                    aux_kwargs["micro_df"] = m_df
        payload = build_signal_review_payload(
            signal_id=sig_id,
            mode="live" if runner.config.live_mode else "paper",
            as_of=as_of_msc,
            symbol=symbol,
            bid=bid_f,
            ask=ask_f,
            htf_tf=htf_tf,
            mtf_tf=mtf_tf,
            ltf_tf=ltf_tf,
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
            min_net_rr=1.5,
            notes=f"manual_trigger_from_flow:{fid}",
            **aux_kwargs,
        )

        missing_tfs = [
            tf_lbl
            for tf_lbl, slot_key in ((htf_tf, "htf"), (mtf_tf, "mtf"), (ltf_tf, "ltf"))
            if not payload["timeframes"][slot_key]["candles"]
        ]
        if missing_tfs:
            raise RuntimeError(
                f"{fid} ({symbol}): Chưa đủ dữ liệu nến đã đóng cho khung {', '.join(missing_tfs)} để gửi sang Boss."
            )

        enqueued = bool(
            boss.enqueue_entry(
                {
                    "flow_id": f"MANUAL({fid})",
                    "origin_flow_id": fid,
                    "origin": f"manual_{fid.lower()}",
                    "trigger_source": "manual",
                    "bypass_cooldown": True,
                    "allow_late_refresh": True,
                    "raw_timeframes": {
                        "htf": htf_tf,
                        "mtf": mtf_tf,
                        "ltf": ltf_tf,
                    },
                    "payload": payload,
                }
            )
        )
        if not enqueued:
            still_on = bool(is_on_fn()) if callable(is_on_fn) else True
            if not still_on:
                raise ValueError("Luồng Boss đang TẮT. Hãy bật Luồng Boss trước khi kích hoạt thủ công.")
            if callable(find_inflight_fn):
                existing_after = find_inflight_fn(fid, trigger_source="manual")
                if isinstance(existing_after, dict):
                    return {
                        "status": "already_inflight",
                        "inflight_state": str(existing_after.get("state") or "queued"),
                        "flow_id": fid,
                        "boss_trigger_id": str(existing_after.get("flow_id") or f"MANUAL({fid})"),
                        "signal_id": str(existing_after.get("signal_id") or sig_id),
                        "symbol": symbol,
                        "mode": payload["mode"],
                        "timeframes": {
                            "ltf": ltf_tf,
                            "mtf": mtf_tf,
                            "htf": htf_tf,
                        },
                        "job": existing_after,
                        "queue_size": int(qsize_fn()) if callable(qsize_fn) else None,
                    }
            raise OverflowError("Hàng đợi Luồng Boss đang đầy, vui lòng thử lại sau.")

        queued_job = find_inflight_fn(fid, trigger_source="manual") if callable(find_inflight_fn) else None
        return {
            "status": "queued",
            "flow_id": fid,
            "boss_trigger_id": f"MANUAL({fid})",
            "signal_id": sig_id,
            "symbol": symbol,
            "mode": payload["mode"],
            "timeframes": {
                "ltf": ltf_tf,
                "mtf": mtf_tf,
                "htf": htf_tf,
            },
            "as_of": payload["as_of"],
            "job": queued_job,
            "queue_size": int(qsize_fn()) if callable(qsize_fn) else None,
        }

    def _load_overrides(self) -> dict[str, dict[str, Any]]:
        paths = (
            (self.config_path,)
            if self._single_custom_config
            else (self.config_path, self.btc_config_path, self.extra_config_path)
        )
        merged: dict[str, dict[str, Any]] = {}
        for p in paths:
            try:
                if p.exists():
                    raw = json.loads(p.read_text(encoding="utf-8"))
                    if isinstance(raw, dict):
                        for k, v in raw.items():
                            if isinstance(v, dict):
                                merged[str(k).upper()] = v
            except Exception:
                pass
        return merged

    def _load_overrides_strict(self) -> dict[str, dict[str, Any]]:
        paths = (
            (self.config_path,)
            if self._single_custom_config
            else (self.config_path, self.btc_config_path, self.extra_config_path)
        )
        merged: dict[str, dict[str, Any]] = {}
        for p in paths:
            if not p.exists():
                continue
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
            except Exception as exc:
                raise ValueError(f"File cấu hình {p} lỗi cú pháp JSON: {exc}") from exc
            if not isinstance(raw, dict):
                raise ValueError(f"File cấu hình {p} phải là JSON object.")
            for k, v in raw.items():
                if isinstance(v, dict):
                    merged[str(k).upper()] = v
        return merged

    def _sync_core_slot_to_symbol_auto_state(self, cfg: ExperimentalFlowConfig) -> None:
        if self.config_store is None or not hasattr(self.config_store, "get_auto_state"):
            return
        fid_up = cfg.flow_id.strip().upper()
        slot_match = 0
        if core_slot_flow_id(cfg.symbol, 1).upper() == fid_up:
            slot_match = 1
        elif core_slot_flow_id(cfg.symbol, 2).upper() == fid_up:
            slot_match = 2
        if slot_match == 0:
            return
        try:
            st = self.config_store.get_auto_state(cfg.symbol)
            if slot_match == 1:
                next_st = replace(
                    st,
                    enabled=bool(cfg.enabled),
                    l1_live_mode=bool(cfg.live_mode),
                    trigger_tf=cfg.trigger_tf,
                    setup_tf=cfg.setup_tf,
                    macro_tf=cfg.macro_tf,
                    displacement_mult=float(cfg.displacement_mult),
                    buffer_atr_mult=float(cfg.buffer_atr_mult),
                    swing_left=int(cfg.swing_left),
                    max_penetration_atr=float(cfg.max_penetration_atr),
                    min_wick_body_ratio=float(cfg.min_wick_body_ratio),
                    eqh_tolerance_atr=float(cfg.eqh_tolerance_atr),
                    primary_rr=float(cfg.primary_rr),
                    max_chase_atr=float(cfg.max_chase_atr),
                    max_mss_body_atr=float(cfg.max_mss_body_atr),
                    l1_sl_min_dist=cfg.sl_min_dist,
                    l1_sl_max_dist=cfg.sl_max_dist,
                    l1_tp_floor=cfg.tp_floor,
                    l1_tp_ceiling=cfg.tp_ceiling,
                    l1_max_sl_atr=cfg.max_sl_atr,
                    l1_max_sl_chase_atr=cfg.max_sl_chase_atr,
                    l1_ob_only=cfg.ob_only,
                    l1_align_setup=bool(cfg.align_setup_bias),
                    l1_london_ny_only=bool(cfg.london_ny_only),
                )
            else:
                next_st = replace(
                    st,
                    l2_enabled=bool(cfg.enabled),
                    l2_live_mode=bool(cfg.live_mode),
                    l2_trigger_tf=cfg.trigger_tf,
                    l2_setup_tf=cfg.setup_tf,
                    l2_macro_tf=cfg.macro_tf,
                    l2_buffer_atr_mult=float(cfg.buffer_atr_mult),
                    l2_swing_left=int(cfg.swing_left),
                    max_penetration_atr=float(cfg.max_penetration_atr),
                    min_wick_body_ratio=float(cfg.min_wick_body_ratio),
                    eqh_tolerance_atr=float(cfg.eqh_tolerance_atr),
                    l2_min_penetration_atr=float(cfg.min_penetration_atr),
                    l2_primary_rr=float(cfg.primary_rr),
                    l2_min_opposing_rr=float(cfg.min_opposing_rr) if cfg.min_opposing_rr is not None else st.l2_min_opposing_rr,
                    l2_max_opposing_rr=float(cfg.max_opposing_rr) if cfg.max_opposing_rr is not None else st.l2_max_opposing_rr,
                    l2_min_pool_score=cfg.min_pool_score,
                    l2_allow_counter_setup=bool(cfg.allow_counter_setup),
                    l2_sl_min_dist=cfg.sl_min_dist,
                    l2_sl_max_dist=cfg.sl_max_dist,
                    l2_tp_floor=cfg.tp_floor,
                    l2_tp_ceiling=cfg.tp_ceiling,
                    l2_max_sl_atr=cfg.max_sl_atr,
                    l2_max_sl_chase_atr=cfg.max_sl_chase_atr,
                    l2_exclude_htf_swing=bool(cfg.exclude_htf_swing),
                )
            if next_st != st:
                self.config_store.save_auto_state(next_st, symbol=cfg.symbol)
        except Exception as exc:
            logger.debug("[%s] Không thể đồng bộ ngược paper_symbol_auto_state: %s", fid_up, exc)

    def _resolve_seed_sync_target(self) -> Path | None:
        if self.config_path.resolve() != FLOWS_SEED_CONFIG_PATH.resolve():
            return self.config_path
        if self.config_store is None:
            return None
        raw_db = getattr(self.config_store, "db_path", None)
        if raw_db is None or str(raw_db) == ":memory:":
            return None
        db_res = Path(raw_db).resolve()
        prod_data_dir = (ROOT_DIR / "data").resolve()
        if db_res.parent == prod_data_dir:
            return FLOWS_SEED_CONFIG_PATH
        cand_ws_seed = db_res.parent.parent / "configs" / "flows_seed.json"
        if cand_ws_seed.exists():
            return cand_ws_seed
        return None

    @staticmethod
    def _atomic_write_json(target_path: Path, payload: dict[str, Any]) -> None:
        import tempfile as _tempfile

        target_path.parent.mkdir(parents=True, exist_ok=True)
        existing_payload: dict[str, Any] = {}
        if target_path.exists():
            try:
                loaded = json.loads(target_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    existing_payload = loaded
            except Exception:
                existing_payload = {}
        merged_out = dict(existing_payload)
        for fid, cfg_dict in payload.items():
            prev_item = existing_payload.get(fid)
            if isinstance(prev_item, dict):
                item_out = {**prev_item, **cfg_dict}
                if "enabled" in prev_item:
                    item_out["enabled"] = cfg_dict.get("enabled", prev_item["enabled"])
                if "live_mode" in prev_item:
                    item_out["live_mode"] = cfg_dict.get("live_mode", prev_item["live_mode"])
                merged_out[fid] = item_out
            else:
                merged_out[fid] = cfg_dict
        with _tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(target_path.parent),
            prefix=f".{target_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_p = Path(fh.name)
            json.dump(merged_out, fh, indent=2, ensure_ascii=False)
            fh.write("\n")
        try:
            os.replace(tmp_p, target_path)
        finally:
            if tmp_p.exists():
                try:
                    tmp_p.unlink()
                except OSError:
                    pass

    def _save_overrides(self) -> None:
        if self._use_db_config and self.config_store is not None:
            payload = {fid: asdict(r.config) for fid, r in self.runners.items()}
            self.config_store.save_all_experimental_flow_configs(payload)
            self._last_db_version = self.config_store.get_experimental_flow_configs_version()
            seed_target = self._resolve_seed_sync_target()
            if seed_target is not None:
                try:
                    self._atomic_write_json(seed_target, payload)
                except Exception as seed_exc:
                    logger.warning("Không thể đồng bộ cấu hình sang %s: %s", seed_target, seed_exc)
            return
        self.config_path.parent.mkdir(parents=True, exist_ok=True)
        if self._single_custom_config or self.config_path.resolve() == self.btc_config_path.resolve():
            payload = {fid: asdict(r.config) for fid, r in self.runners.items()}
            self.config_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        else:
            xau_payload = {
                fid: asdict(r.config)
                for fid, r in self.runners.items()
                if fid in XAU_FLOW_IDS
            }
            btc_payload = {
                fid: asdict(r.config)
                for fid, r in self.runners.items()
                if fid in BTC_FLOW_IDS
            }
            extra_payload = {
                fid: asdict(r.config)
                for fid, r in self.runners.items()
                if fid not in XAU_FLOW_IDS and fid not in BTC_FLOW_IDS
            }
            if extra_payload and self.extra_config_path.resolve() == self.config_path.resolve():
                xau_payload = {**xau_payload, **extra_payload}
                extra_payload = {}
            elif extra_payload and self.extra_config_path.resolve() == self.btc_config_path.resolve():
                btc_payload = {**btc_payload, **extra_payload}
                extra_payload = {}
            self.config_path.write_text(json.dumps(xau_payload, indent=2, ensure_ascii=False), encoding="utf-8")
            self.btc_config_path.parent.mkdir(parents=True, exist_ok=True)
            self.btc_config_path.write_text(json.dumps(btc_payload, indent=2, ensure_ascii=False), encoding="utf-8")
            if extra_payload:
                self.extra_config_path.parent.mkdir(parents=True, exist_ok=True)
                self.extra_config_path.write_text(json.dumps(extra_payload, indent=2, ensure_ascii=False), encoding="utf-8")
        try:
            self._last_config_mtime = self._current_mtimes()
        except OSError:
            pass

    def _resolve_structural_migration_cutoff_utc(
        self,
        runner: ExperimentalFlowRunner,
        old_cfg: ExperimentalFlowConfig,
        new_cfg: ExperimentalFlowConfig,
    ) -> pd.Timestamp:
        candidates: list[pd.Timestamp] = []
        if runner._last_processed_tick_sig is not None:
            try:
                candidates.append(pd.to_datetime(int(runner._last_processed_tick_sig[0]), unit="ms", utc=True))
            except Exception:
                pass
        get_q = getattr(self.market_data, "get_latest_quote", None)
        if callable(get_q):
            for sym_cand in {old_cfg.symbol, new_cfg.symbol}:
                try:
                    q_latest = get_q(sym_cand)
                    q_ms = getattr(q_latest, "time_msc", None) if q_latest is not None else None
                    if isinstance(q_ms, (int, float)) and q_ms > 0:
                        candidates.append(pd.to_datetime(int(q_ms), unit="ms", utc=True))
                except Exception:
                    pass
        for tf_key, df_tf in (runner._latest_closed_frames or {}).items():
            if df_tf is not None and not df_tf.empty and "datetime" in df_tf.columns:
                try:
                    tf_dt = TIMEFRAMES.get(tf_key)
                    if tf_dt is not None:
                        candidates.append(pd.to_datetime(df_tf.iloc[-1]["datetime"], utc=True) + tf_dt)
                except Exception:
                    pass
        if candidates:
            return max(candidates)
        return pd.Timestamp(datetime.now(timezone.utc))

    def _reset_runner_on_structural_change(
        self,
        runner: ExperimentalFlowRunner,
        old_cfg: ExperimentalFlowConfig,
        new_cfg: ExperimentalFlowConfig,
    ) -> None:
        mig_cut = self._resolve_structural_migration_cutoff_utc(runner, old_cfg, new_cfg)
        runner._last_trigger_at = None
        runner._last_evaluated_bar_ts = None
        runner._ict_2022_seen_zones.clear()
        runner._silver_bullet_seen_zones.clear()
        runner._silver_bullet_used_windows.clear()
        runner._ote_seen_zones.clear()
        runner._clear_pending_quote_retry()
        runner._structural_migrated_at_utc = mig_cut

    def _refresh_effective_config_snapshot(self) -> None:
        from .effective_config import EffectiveConfigSnapshot, compute_config_hash, resolve_effective_config_snapshot

        snap = resolve_effective_config_snapshot(
            db_path=self.config_store.db_path if (self._use_db_config and self.config_store is not None) else None,
            root_dir=ROOT_DIR,
            config_paths=(self.config_path, self.btc_config_path, self.extra_config_path),
        )
        updated_flows = []
        overlaid = False
        for fec in snap.flows:
            r_cur = self.runners.get(fec.flow_id)
            if r_cur is not None and r_cur.config != fec.config:
                updated_flows.append(replace(fec, config=replace(r_cur.config)))
                overlaid = True
            else:
                updated_flows.append(fec)
        if overlaid:
            new_tuple = tuple(updated_flows)
            snap = EffectiveConfigSnapshot(
                flows=new_tuple,
                config_hash=compute_config_hash([f.config for f in new_tuple]),
                degraded_reasons=snap.degraded_reasons,
                schema_version=snap.schema_version,
            )
        self.effective_config_snapshot = snap
        if self.live_executor is not None and hasattr(self.live_executor, "effective_config_snapshot"):
            try:
                self.live_executor.effective_config_snapshot = snap
            except Exception:
                pass

    def _apply_reloaded_overrides(self, overrides: dict[str, dict[str, Any]]) -> bool:
        changed = False
        for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
            runner = self.runners.get(base_cfg.flow_id)
            if runner is None:
                continue
            ov = overrides.get(base_cfg.flow_id)
            if not isinstance(ov, dict):
                continue
            new_cfg = _merge_flow_config(base_cfg, ov)
            mode_or_sym_changed = (
                new_cfg.live_mode != runner.config.live_mode
                or new_cfg.symbol.strip().casefold() != runner.config.symbol.strip().casefold()
            )
            if mode_or_sym_changed and runner.has_open_position_for_mode(runner.config.live_mode):
                _log_warn_throttled(
                    f"hot_reload_guard_{base_cfg.flow_id}",
                    "[HOT-RELOAD BLOCKED] %s đang có vị thế mở — từ chối đổi chế độ/symbol từ cấu hình, "
                    "giữ nguyên live_mode=%s symbol=%s",
                    base_cfg.flow_id,
                    runner.config.live_mode,
                    runner.config.symbol,
                )
                new_cfg = replace(
                    new_cfg,
                    live_mode=runner.config.live_mode,
                    symbol=runner.config.symbol,
                )
            if new_cfg != runner.config:
                old_cfg = runner.config
                runner.config = new_cfg
                if (
                    old_cfg.trigger_tf != new_cfg.trigger_tf
                    or old_cfg.setup_tf != new_cfg.setup_tf
                    or old_cfg.macro_tf != new_cfg.macro_tf
                    or old_cfg.poi_kind != new_cfg.poi_kind
                    or old_cfg.symbol.strip().casefold() != new_cfg.symbol.strip().casefold()
                ):
                    self._reset_runner_on_structural_change(runner, old_cfg, new_cfg)
                elif not new_cfg.enabled:
                    runner._clear_pending_quote_retry()
                changed = True
        if changed:
            self._refresh_effective_config_snapshot()
        return changed

    def sync_from_disk_if_changed(self) -> bool:
        try:
            if self._use_db_config and self.config_store is not None:
                ver = self.config_store.get_experimental_flow_configs_version()
                if ver[1] == 0 or ver == self._last_db_version:
                    return False
                overrides = self.config_store.get_experimental_flow_configs()
                changed = self._apply_reloaded_overrides(overrides)
                self._last_db_version = ver
                return changed
            mtimes = self._current_mtimes()
            if mtimes == (-1.0, -1.0, -1.0) or mtimes == self._last_config_mtime:
                return False
            overrides = self._load_overrides_strict()
            changed = self._apply_reloaded_overrides(overrides)
            self._last_config_mtime = mtimes
            return changed
        except Exception as exc:
            _log_warn_throttled(
                "hot_reload_json",
                "[HOT-RELOAD ERROR] Không nạp được cấu hình luồng chuyên biệt (giữ nguyên cấu hình cũ): %s",
                exc,
            )
            return False

    sync_from_store_if_changed = sync_from_disk_if_changed

    def required_timeframes(self, symbol: str) -> set[str]:
        tfs: set[str] = set()
        for runner in self.runners.values():
            if runner.config.enabled and runner.config.symbol.casefold() == symbol.strip().casefold():
                tfs |= runner.required_timeframes()
        return tfs

    def retry_pending_quote(self, quote: Quote) -> None:
        sym_cf = quote.symbol.strip().casefold()
        for runner in self.runners.values():
            if runner.has_pending_quote_retry() and runner.config.symbol.strip().casefold() == sym_cf:
                try:
                    runner._try_pending_quote_retry(quote)
                except Exception as exc:
                    err_txt = f"{type(exc).__name__}: {exc}"
                    runner._last_error = err_txt
                    runner._latest_status = f"⚠️ Lỗi xử lý tick: {err_txt}"
                    _log_warn_throttled(
                        f"runner_retry_{runner.config.flow_id}",
                        "[FLOW TICK ERROR] Luồng %s (%s) gặp lỗi khi retry quote_freshness: %s",
                        runner.config.flow_id,
                        runner.config.symbol,
                        err_txt,
                    )

    def on_quote(self, quote: Quote, closed_frames: dict[str, pd.DataFrame]) -> None:
        self.sync_from_disk_if_changed()
        for runner in self.runners.values():
            try:
                runner.on_quote(quote, closed_frames)
            except Exception as exc:
                err_txt = f"{type(exc).__name__}: {exc}"
                runner._last_error = err_txt
                runner._latest_status = f"⚠️ Lỗi xử lý nến/tick: {err_txt}"
                _log_warn_throttled(
                    f"runner_on_quote_{runner.config.flow_id}",
                    "[FLOW TICK ERROR] Luồng %s (%s) gặp lỗi trong on_quote: %s",
                    runner.config.flow_id,
                    runner.config.symbol,
                    err_txt,
                )

    def update_flow_config(self, flow_id: str, **updates: Any) -> dict[str, Any]:
        fid = flow_id.strip().upper()
        if fid not in self.runners:
            raise ValueError(f"Không tìm thấy luồng thử nghiệm {fid!r}.")
        runner = self.runners[fid]
        cur_cfg = runner.config
        draft = replace(cur_cfg)

        has_live_update = updates.get("execution_mode") is not None or updates.get("live_mode") is not None
        next_live = cur_cfg.live_mode
        if updates.get("execution_mode") is not None:
            em = str(updates["execution_mode"]).strip().lower()
            if em not in ("paper", "live"):
                raise ValueError(f"{fid}: execution_mode phải là 'paper' hoặc 'live'.")
            next_live = em == "live"
        elif updates.get("live_mode") is not None:
            next_live = bool(updates["live_mode"])

        if has_live_update:
            if next_live != cur_cfg.live_mode and runner.has_open_position_for_mode(cur_cfg.live_mode):
                cur_lbl = "LIVE MT5" if cur_cfg.live_mode else "Paper"
                raise ValueError(
                    f"{fid}: Đang có vị thế {cur_lbl} mở — hãy đóng vị thế trước khi đổi chế độ Paper/Live."
                )
            if next_live:
                if runner.live_executor is None:
                    raise ValueError(f"{fid}: Dịch vụ Live MT5 chưa sẵn sàng trên server.")
                ensure_fn = getattr(runner.live_executor, "ensure_ready", None)
                if callable(ensure_fn):
                    res_ready = ensure_fn()
                    if isinstance(res_ready, tuple) and len(res_ready) == 2 and not res_ready[0]:
                        raise ValueError(f"{fid}: Không thể bật LIVE MT5 — {res_ready[1]}")
                acct_chk = resolve_live_account(runner.live_executor)
                if not acct_chk.get("ok"):
                    raise ValueError(f"{fid}: Không thể bật LIVE MT5 — {acct_chk.get('error')}")
            draft.live_mode = next_live

        if updates.get("enabled") is not None:
            draft.enabled = bool(updates["enabled"])

        if updates.get("name"):
            draft.name = str(updates["name"]).strip()

        if updates.get("poi_kind"):
            next_poi = str(updates["poi_kind"]).strip().lower()
            if next_poi not in _VALID_POI_KINDS:
                raise ValueError(f"{fid}: Unsupported poi_kind: {next_poi!r}")
            if next_poi != cur_cfg.poi_kind and runner.has_open_position_for_mode(cur_cfg.live_mode):
                raise ValueError(f"{fid}: Không thể đổi poi_kind khi đang có vị thế mở.")
            draft.poi_kind = next_poi
            if next_poi == "ema_pullback":
                draft.align_setup_bias = True

        if updates.get("db_path"):
            next_db = str(updates["db_path"]).strip()
            if next_db != cur_cfg.db_path and runner.has_open_position_for_mode(cur_cfg.live_mode):
                raise ValueError(f"{fid}: Không thể đổi db_path khi đang có vị thế mở.")
            draft.db_path = next_db

        if updates.get("symbol"):
            next_sym = str(updates["symbol"]).strip()
            if next_sym.casefold() != cur_cfg.symbol.casefold() and runner.has_open_position_for_mode(cur_cfg.live_mode):
                raise ValueError(f"{fid}: Không thể đổi symbol khi đang có vị thế mở.")
            draft.symbol = next_sym

        if updates.get("trigger_tf"):
            tf = str(updates["trigger_tf"]).strip()
            if tf not in TIMEFRAMES:
                raise ValueError(f"Unsupported trigger_tf: {tf!r}")
            draft.trigger_tf = tf
        if updates.get("setup_tf"):
            tf = str(updates["setup_tf"]).strip()
            if tf not in TIMEFRAMES:
                raise ValueError(f"Unsupported setup_tf: {tf!r}")
            draft.setup_tf = tf
        if updates.get("macro_tf"):
            tf = str(updates["macro_tf"]).strip()
            if tf not in TIMEFRAMES:
                raise ValueError(f"Unsupported macro_tf: {tf!r}")
            draft.macro_tf = tf
        if TIMEFRAMES[draft.trigger_tf] >= TIMEFRAMES[draft.setup_tf]:
            raise ValueError(f"{fid}: Trigger TF ({draft.trigger_tf}) phải nhỏ hơn Setup TF ({draft.setup_tf}).")
        if TIMEFRAMES[draft.setup_tf] > TIMEFRAMES[draft.macro_tf]:
            raise ValueError(f"{fid}: Setup TF ({draft.setup_tf}) phải <= Macro TF ({draft.macro_tf}).")
        if (
            (draft.trigger_tf, draft.setup_tf, draft.macro_tf)
            != (cur_cfg.trigger_tf, cur_cfg.setup_tf, cur_cfg.macro_tf)
            and runner.has_open_position_for_mode(cur_cfg.live_mode)
        ):
            raise ValueError(f"{fid}: Không thể đổi khung thời gian khi đang có vị thế mở.")

        def _pos_float(key: str, digits: int, allow_zero: bool = False) -> float | None:
            raw = updates.get(key)
            if raw is None:
                return None
            val = float(raw)
            if not math.isfinite(val) or (val < 0 if allow_zero else val <= 0):
                op = ">= 0" if allow_zero else "> 0"
                raise ValueError(f"{fid}: {key} phải là số hữu hạn {op}.")
            return round(val, digits)

        if (v := _pos_float("displacement_mult", 2)) is not None:
            draft.displacement_mult = v
        if (v := _pos_float("buffer_atr_mult", 2)) is not None:
            draft.buffer_atr_mult = v
        if updates.get("swing_left") is not None:
            draft.swing_left = max(1, int(updates["swing_left"]))
        if (v := _pos_float("primary_rr", 2)) is not None:
            draft.primary_rr = v
        if (v := _pos_float("max_chase_atr", 2)) is not None:
            draft.max_chase_atr = v
        if (v := _pos_float("max_mss_body_atr", 2)) is not None:
            draft.max_mss_body_atr = v
        if updates.get("zone_ttl_bars") is not None:
            draft.zone_ttl_bars = max(1, int(updates["zone_ttl_bars"]))
        if updates.get("retest_window_bars") is not None:
            draft.retest_window_bars = max(1, int(updates["retest_window_bars"]))
        if (v := _pos_float("min_penetration_atr", 3, allow_zero=True)) is not None:
            draft.min_penetration_atr = v
        if (v := _pos_float("max_penetration_atr", 2)) is not None:
            draft.max_penetration_atr = v
        if (v := _pos_float("min_wick_body_ratio", 2)) is not None:
            draft.min_wick_body_ratio = v
        if (v := _pos_float("min_body_ratio", 2)) is not None:
            if v > 1.0:
                raise ValueError(f"{fid}: min_body_ratio ({v}) không được vượt quá 1.0.")
            draft.min_body_ratio = v
        if (v := _pos_float("retest_tol_atr", 3, allow_zero=True)) is not None:
            draft.retest_tol_atr = v
        if (v := _pos_float("eqh_tolerance_atr", 3)) is not None:
            draft.eqh_tolerance_atr = v
        if updates.get("allow_counter_setup") is not None:
            draft.allow_counter_setup = bool(updates["allow_counter_setup"])
        if (v := _pos_float("min_pool_score", 2, allow_zero=True)) is not None:
            draft.min_pool_score = v
        if updates.get("exclude_htf_swing") is not None:
            draft.exclude_htf_swing = bool(updates["exclude_htf_swing"])
        if updates.get("breakout_lookback") is not None:
            draft.breakout_lookback = max(5, int(updates["breakout_lookback"]))
        if updates.get("clear_max_box_width_atr") or (
            "max_box_width_atr" in updates and updates["max_box_width_atr"] is None
        ):
            draft.max_box_width_atr = None
        elif (v := _pos_float("max_box_width_atr", 2, allow_zero=True)) is not None:
            draft.max_box_width_atr = v if v > 0 else None
        if updates.get("clear_macro_swing_left") or ("macro_swing_left" in updates and updates["macro_swing_left"] is None):
            draft.macro_swing_left = None
        elif "macro_swing_left" in updates:
            draft.macro_swing_left = max(1, int(updates["macro_swing_left"]))
        if (v := _pos_float("min_stretch_atr", 2, allow_zero=True)) is not None:
            draft.min_stretch_atr = v
        if (v := _pos_float("initial_balance", 2)) is not None:
            draft.initial_balance = v
        if updates.get("clear_max_macro_e21_overshoot_atr") or (
            "max_macro_e21_overshoot_atr" in updates and updates["max_macro_e21_overshoot_atr"] is None
        ):
            draft.max_macro_e21_overshoot_atr = None
        elif (v := _pos_float("max_macro_e21_overshoot_atr", 2, allow_zero=True)) is not None:
            draft.max_macro_e21_overshoot_atr = v
        if updates.get("clear_max_macro_e21_counter_atr") or (
            "max_macro_e21_counter_atr" in updates and updates["max_macro_e21_counter_atr"] is None
        ):
            draft.max_macro_e21_counter_atr = None
        elif (v := _pos_float("max_macro_e21_counter_atr", 2, allow_zero=True)) is not None:
            draft.max_macro_e21_counter_atr = v
        if updates.get("clear_counter_htf_min_macro_stretch_atr") or (
            "counter_htf_min_macro_stretch_atr" in updates and updates["counter_htf_min_macro_stretch_atr"] is None
        ):
            draft.counter_htf_min_macro_stretch_atr = None
        elif (v := _pos_float("counter_htf_min_macro_stretch_atr", 2, allow_zero=True)) is not None:
            draft.counter_htf_min_macro_stretch_atr = v
        if updates.get("clear_max_setup_e21_stretch_atr") or (
            "max_setup_e21_stretch_atr" in updates and updates["max_setup_e21_stretch_atr"] is None
        ):
            draft.max_setup_e21_stretch_atr = None
        elif (v := _pos_float("max_setup_e21_stretch_atr", 2, allow_zero=True)) is not None:
            draft.max_setup_e21_stretch_atr = v
        if (v := _pos_float("failed_pool_cooldown_hours", 2, allow_zero=True)) is not None:
            draft.failed_pool_cooldown_hours = v
        if updates.get("clear_min_opposing_htf_ob_room_r") or (
            "min_opposing_htf_ob_room_r" in updates and updates["min_opposing_htf_ob_room_r"] is None
        ):
            draft.min_opposing_htf_ob_room_r = None
        elif (v := _pos_float("min_opposing_htf_ob_room_r", 2, allow_zero=True)) is not None:
            draft.min_opposing_htf_ob_room_r = v if v > 0 else None
        if updates.get("clear_htf_bias_tf") or ("htf_bias_tf" in updates and updates["htf_bias_tf"] is None):
            draft.htf_bias_tf = None
        elif updates.get("htf_bias_tf"):
            htf_v = str(updates["htf_bias_tf"]).strip()
            if htf_v not in TIMEFRAMES:
                raise ValueError(f"{fid}: Unsupported htf_bias_tf: {htf_v!r}")
            draft.htf_bias_tf = htf_v
        if draft.htf_bias_tf and TIMEFRAMES[draft.htf_bias_tf] < TIMEFRAMES[draft.macro_tf]:
            raise ValueError(f"{fid}: htf_bias_tf ({draft.htf_bias_tf}) không được nhỏ hơn Macro TF ({draft.macro_tf}).")
        if updates.get("rsi_period") is not None:
            draft.rsi_period = max(5, int(updates["rsi_period"]))
        if updates.get("div_lookback_bars") is not None:
            draft.div_lookback_bars = max(15, int(updates["div_lookback_bars"]))
        if (v := _pos_float("min_rsi_diff", 2, allow_zero=True)) is not None:
            draft.min_rsi_diff = v
        if (v := _pos_float("rsi_extreme_low", 1)) is not None:
            draft.rsi_extreme_low = v
        if (v := _pos_float("rsi_extreme_high", 1)) is not None:
            draft.rsi_extreme_high = v
        if not (0.0 < float(draft.rsi_extreme_low) < float(draft.rsi_extreme_high) < 100.0):
            raise ValueError(
                f"{fid}: Yêu cầu 0 < rsi_extreme_low ({draft.rsi_extreme_low}) < rsi_extreme_high ({draft.rsi_extreme_high}) < 100."
            )
        if (v := _pos_float("min_rsi_mid_cool", 1, allow_zero=True)) is not None:
            draft.min_rsi_mid_cool = v
        if updates.get("allow_double_sweep") is not None:
            draft.allow_double_sweep = bool(updates["allow_double_sweep"])
        if updates.get("clear_max_macro_adx") or ("max_macro_adx" in updates and updates["max_macro_adx"] is None):
            draft.max_macro_adx = None
        elif (v := _pos_float("max_macro_adx", 2)) is not None:
            draft.max_macro_adx = v
        if updates.get("clear_max_setup_adx") or ("max_setup_adx" in updates and updates["max_setup_adx"] is None):
            draft.max_setup_adx = None
        elif (v := _pos_float("max_setup_adx", 2)) is not None:
            draft.max_setup_adx = v
        if updates.get("bb_period") is not None:
            draft.bb_period = max(5, int(updates["bb_period"]))
        if (v := _pos_float("bb_std", 2)) is not None:
            draft.bb_std = v
        if (v := _pos_float("min_setup_e21_stretch_atr", 2, allow_zero=True)) is not None:
            draft.min_setup_e21_stretch_atr = v
        if updates.get("clear_d1_trend_align_adx") or (
            "d1_trend_align_adx" in updates and updates["d1_trend_align_adx"] is None
        ):
            draft.d1_trend_align_adx = None
        elif (v := _pos_float("d1_trend_align_adx", 2)) is not None:
            draft.d1_trend_align_adx = v
        if updates.get("london_ny_only") is not None:
            draft.london_ny_only = bool(updates["london_ny_only"])
        if updates.get("asia_weekend_only") is not None:
            draft.asia_weekend_only = bool(updates["asia_weekend_only"])
        if updates.get("require_sweep_confirm") is not None:
            draft.require_sweep_confirm = bool(updates["require_sweep_confirm"])
        if updates.get("sweep_lookback_bars") is not None:
            draft.sweep_lookback_bars = max(4, int(updates["sweep_lookback_bars"]))
        if (v := _pos_float("same_side_sl_cooldown_hours", 2, allow_zero=True)) is not None:
            draft.same_side_sl_cooldown_hours = v
        for sess_fld in ("session_start_utc", "session_end_utc", "late_session_start_utc"):
            if updates.get(f"clear_{sess_fld}") or (sess_fld in updates and updates[sess_fld] is None):
                setattr(draft, sess_fld, None)
            elif sess_fld in updates and updates[sess_fld] is not None:
                try:
                    h_val = int(updates[sess_fld])
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"{fid}: {sess_fld} phải là số nguyên 0..23.") from exc
                if not (0 <= h_val <= 23):
                    raise ValueError(f"{fid}: {sess_fld} phải nằm trong [0..23].")
                setattr(draft, sess_fld, h_val)
        if updates.get("clear_late_session_max_setup_e21_stretch_atr") or (
            "late_session_max_setup_e21_stretch_atr" in updates
            and updates["late_session_max_setup_e21_stretch_atr"] is None
        ):
            draft.late_session_max_setup_e21_stretch_atr = None
        elif (v := _pos_float("late_session_max_setup_e21_stretch_atr", 2, allow_zero=True)) is not None:
            draft.late_session_max_setup_e21_stretch_atr = v
        if updates.get("align_setup_bias") is not None:
            next_align = bool(updates["align_setup_bias"])
            if draft.poi_kind == "ema_pullback" and not next_align:
                raise ValueError(
                    f"{fid}: Luồng ema_pullback bắt buộc đồng thuận Setup == Macro (align_setup_bias=True)."
                )
            draft.align_setup_bias = next_align
        for bool_fld in (
            "ob_only",
            "composite_poi",
            "enable_fvg_inducement_shield",
            "weekend_require_mss",
            "trigger_invalidation",
            "block_on_4h_ob_wall",
        ):
            if updates.get(bool_fld) is not None:
                setattr(draft, bool_fld, bool(updates[bool_fld]))
        if updates.get("tp_mode") is not None:
            tpm_val = str(updates["tp_mode"]).strip().lower()
            if tpm_val not in liquidity_context.VALID_TP_MODES:
                raise ValueError(f"{fid}: tp_mode không hợp lệ: {tpm_val!r}.")
            draft.tp_mode = tpm_val
        for dol_fld, dol_digits, dol_allow_z in (
            ("min_effective_rr", 2, False),
            ("max_dol_rr_cap", 2, False),
            ("outward_extra_rr", 2, True),
            ("dol_front_run_atr", 3, True),
            ("wall_front_pad_atr", 3, True),
            ("inward_min_score", 2, True),
            ("outward_min_score", 2, True),
            ("hard_wall_min_rr", 2, True),
        ):
            if (v := _pos_float(dol_fld, dol_digits, allow_zero=dol_allow_z)) is not None:
                setattr(draft, dol_fld, v)
        if float(draft.min_effective_rr) > float(draft.max_dol_rr_cap):
            raise ValueError(
                f"{fid}: min_effective_rr ({draft.min_effective_rr}) không được lớn hơn max_dol_rr_cap ({draft.max_dol_rr_cap})."
            )
        for opt_fld in (
            "buffer_cap_atr",
            "sl_min_dist",
            "sl_max_dist",
            "max_sl_atr",
            "max_sl_chase_atr",
            "tp_floor",
            "tp_ceiling",
            "min_opposing_rr",
            "max_opposing_rr",
        ):
            if updates.get(f"clear_{opt_fld}") or (opt_fld in updates and updates[opt_fld] is None):
                setattr(draft, opt_fld, None)
            elif opt_fld in updates and updates[opt_fld] is not None:
                digits = 2 if opt_fld in ("max_sl_atr", "max_sl_chase_atr", "min_opposing_rr", "max_opposing_rr") else 4
                val = _pos_float(opt_fld, digits)
                setattr(draft, opt_fld, val)

        eff_min_opp_rr = draft.min_opposing_rr if draft.min_opposing_rr is not None else float(MIN_OPPOSING_RR)
        eff_max_opp_rr = draft.max_opposing_rr if draft.max_opposing_rr is not None else float(MAX_OPPOSING_RR)
        if eff_min_opp_rr > eff_max_opp_rr:
            raise ValueError(
                f"{fid}: min_opposing_rr ({eff_min_opp_rr}) không được lớn hơn max_opposing_rr ({eff_max_opp_rr})."
            )

        rprof_exp = get_risk_profile(draft.symbol)
        eff_sl_min = draft.sl_min_dist if draft.sl_min_dist is not None else float(rprof_exp.abs_min_dist)
        eff_sl_max = draft.sl_max_dist if draft.sl_max_dist is not None else float(rprof_exp.max_dist)
        if eff_sl_min > eff_sl_max:
            raise ValueError(f"{fid}: sl_min_dist ({eff_sl_min}) không được lớn hơn sl_max_dist ({eff_sl_max}).")
        eff_tp_floor = draft.tp_floor if draft.tp_floor is not None else float(rprof_exp.tp_floor)
        eff_tp_ceil = draft.tp_ceiling if draft.tp_ceiling is not None else float(rprof_exp.tp_ceiling)
        if eff_tp_floor > eff_tp_ceil:
            raise ValueError(f"{fid}: tp_floor ({eff_tp_floor}) không được lớn hơn tp_ceiling ({eff_tp_ceil}).")
        is_sfp_like = draft.poi_kind in ("sfp_sweep", "key_liquidity_sfp", "swing_sweep_div")
        eff_sl_atr = draft.max_sl_atr if draft.max_sl_atr is not None else float(MAX_SL_ATR_L2 if is_sfp_like else MAX_SL_ATR_L1)
        eff_chase_atr = draft.max_sl_chase_atr if draft.max_sl_chase_atr is not None else float(MAX_SL_CHASE_ATR_L2 if is_sfp_like else MAX_SL_CHASE_ATR_L1)
        if eff_sl_atr > eff_chase_atr:
            raise ValueError(f"{fid}: max_sl_atr ({eff_sl_atr}) không được lớn hơn max_sl_chase_atr ({eff_chase_atr}).")

        structural_changed = (
            cur_cfg.trigger_tf != draft.trigger_tf
            or cur_cfg.setup_tf != draft.setup_tf
            or cur_cfg.macro_tf != draft.macro_tf
            or cur_cfg.poi_kind != draft.poi_kind
            or cur_cfg.symbol.strip().casefold() != draft.symbol.strip().casefold()
        )
        runner.config = draft
        if structural_changed:
            self._reset_runner_on_structural_change(runner, cur_cfg, draft)
        elif not draft.enabled:
            runner._clear_pending_quote_retry()
        self._save_overrides()
        self._sync_core_slot_to_symbol_auto_state(draft)
        self._refresh_effective_config_snapshot()
        try:
            from .config_ledger import append_config_ledger_entry

            ledger_anchor: Path | str | None = None
            if self.config_store is not None:
                ledger_anchor = self.config_store.db_path
            elif self.journal_path is not None:
                ledger_anchor = Path(self.journal_path).parent
            if ledger_anchor is not None:
                append_config_ledger_entry(
                    flow_id=fid,
                    symbol=draft.symbol,
                    old_cfg=asdict(cur_cfg),
                    new_cfg=asdict(draft),
                    actor="webapp_runtime",
                    api_synced=True,
                    data_dir_or_db=ledger_anchor,
                )
        except Exception:
            pass
        return runner.snapshot()

    def status_all(self) -> dict[str, Any]:
        self.sync_from_disk_if_changed()
        shared_live_ctx: dict[str, Any] | None = None
        if self.live_executor is not None and any(r.config.live_mode for r in self.runners.values()):
            live_store = getattr(self.live_executor, "store", None)
            account = resolve_live_account(self.live_executor)
            try:
                all_open = self.live_executor.open_positions()
            except Exception:
                all_open = []
            all_hist = live_store.get_history(limit=100) if live_store is not None else []
            if live_store is not None and hasattr(live_store, "get_position_origins_bulk"):
                origins_map = live_store.get_position_origins_bulk(
                    [str(p.get("position_id", "")) for p in all_open]
                    + [t.position.position_id for t in all_hist]
                )
            else:
                origins_map = {}
            if live_store is not None and hasattr(live_store, "get_close_notes_bulk"):
                try:
                    close_notes_map = live_store.get_close_notes_bulk([t.position.position_id for t in all_hist])
                except Exception:
                    close_notes_map = {}
            else:
                close_notes_map = {}
            shared_live_ctx = {
                "account": account,
                "all_open": all_open,
                "all_hist": all_hist,
                "origins_map": origins_map,
                "close_notes_map": close_notes_map,
            }
        return {
            "flows": [r.snapshot(shared_live_ctx=shared_live_ctx) for r in self.runners.values()],
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }


FlowManager = ExperimentalFlowManager
