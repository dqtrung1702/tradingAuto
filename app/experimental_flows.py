from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
import math
import os
from pathlib import Path
import sqlite3
import sys
import time
from typing import Any, Sequence

import numpy as np
import pandas as pd

from .config import Settings
from .configs import (
    DEAD_ROLLOVER_END_HOUR_UTC,
    DEAD_ROLLOVER_END_MINUTE_UTC,
    DEAD_ROLLOVER_START_HOUR_UTC,
    EFFECTIVE_BUFFER_CAP_ATR,
    L1_MAX_CHASE_ATR,
    L1_MAX_MSS_BODY_ATR,
    LONDON_NY_SESSION_END_HOUR_UTC,
    LONDON_NY_SESSION_START_HOUR_UTC,
    MAX_QUOTE_AGE_SECONDS,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    PRIMARY_RR,
    QUOTE_FRESHNESS_RETRY_SECONDS,
    THICK_ZONE_CE_THRESHOLD_ATR,
    US_SESSION_HOURS_UTC,
    US_SESSION_MAX_SL_MULT,
    get_risk_profile,
    resolve_dynamic_sl_tp_bounds,
    risk_profiles,
)
from .execution_mode import BLOCKED, compute_effective_mode
from .indicators import atr, wilder_rsi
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
from . import tuning_journal
from .paper_api import PaperTradingService
from .paper_store import PaperStore
from .paper_trading import Quote, entry_price
from .smc_strategy import (
    Bias,
    SMCZone,
    confirmed_swings,
    detect_poi_zones_by_kind,
    determine_structure_bias,
    find_liquidity_pools,
    find_order_blocks,
    find_standalone_sfp_sweep,
    has_mss_displacement,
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
EXPERIMENTAL_CONFIG_PATH = ROOT_DIR / "configs" / "experimental_flows_config.json"
BTC_FLOWS_CONFIG_PATH = ROOT_DIR / "configs" / "btc_flows_config.json"
DEFAULT_PAPER_DB_PATH = ROOT_DIR / "data" / "paper_trading.sqlite3"
_LIVE_PIT_ARCHIVE_KEY: tuple[str, float] = ("", -1.0)
_LIVE_PIT_ARCHIVE_BY_SYM: dict[str, Any] = {}
_ORIG_GET_EXT_POOLS = liquidity_context.get_external_liquidity_pools


def _reset_live_pit_archive_cache() -> None:
    global _LIVE_PIT_ARCHIVE_KEY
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
                if cur_key != _LIVE_PIT_ARCHIVE_KEY:
                    _LIVE_PIT_ARCHIVE_BY_SYM.clear()
                    _LIVE_PIT_ARCHIVE_KEY = cur_key
                sym_up = symbol.strip().upper()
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


_LEGACY_JSON_LAST_GOOD: dict[str, dict[str, dict[str, Any]]] = {}
_DB_FLOW_OVERRIDES_LAST_GOOD: dict[str, dict[str, dict[str, Any]]] = {}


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
            base_root / "configs" / "experimental_flows_config.json",
            base_root / "configs" / "btc_flows_config.json",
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
            file_map: dict[str, dict[str, Any]] = {}
            if isinstance(raw, dict):
                for k, v in raw.items():
                    if isinstance(v, dict):
                        file_map[str(k).strip().upper()] = v
            _LEGACY_JSON_LAST_GOOD[path_key] = file_map
            merged.update(file_map)
        except Exception as exc:
            logger.error(
                "Lỗi đọc/parse cấu hình JSON %s (%s) — giữ lại bản cache hợp lệ gần nhất nếu có.",
                path,
                exc,
            )
            cached_map = _LEGACY_JSON_LAST_GOOD.get(path_key)
            if cached_map:
                merged.update(cached_map)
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
                if isinstance(parsed, dict) and fid_key:
                    out[fid_key] = parsed
            except Exception as row_exc:
                logger.error(
                    "Lỗi parse experimental_flow_configs[%s] từ %s: %s",
                    fid_key,
                    db_path,
                    row_exc,
                )
                if fid_key in prev_good:
                    out[fid_key] = dict(prev_good[fid_key])
        _DB_FLOW_OVERRIDES_LAST_GOOD[db_key] = {k: dict(v) for k, v in out.items()}
        return out
    except Exception as db_exc:
        logger.error(
            "Lỗi đọc experimental_flow_configs từ %s (%s) — dùng bản cache hợp lệ gần nhất nếu có.",
            db_path,
            db_exc,
        )
        cached_db = _DB_FLOW_OVERRIDES_LAST_GOOD.get(db_key)
        return {k: dict(v) for k, v in cached_db.items()} if cached_db else {}
    finally:
        if conn is not None:
            conn.close()


def _merge_flow_config(base_cfg: ExperimentalFlowConfig, ov: dict[str, Any] | None) -> ExperimentalFlowConfig:
    """Trộn `ov` vào `base_cfg` qua `asdict`, bảo toàn 100% toàn bộ field mới (kể cả RSI/Divergence/SL-TP)."""
    base_dict = asdict(base_cfg)
    if not isinstance(ov, dict) or not ov:
        return ExperimentalFlowConfig(**base_dict)
    merged_dict = {**base_dict, **{k: v for k, v in ov.items() if k in base_dict}}
    merged_dict["flow_id"] = base_cfg.flow_id
    return ExperimentalFlowConfig(**merged_dict)


def load_all_flow_overrides(
    db_path: Path | None = None,
    *,
    root_dir: Path | None = None,
    config_paths: Sequence[Path] | None = None,
) -> dict[str, dict[str, Any]]:
    """Giải cấu hình override thống nhất (100% Read-Only, khớp tuyệt đối với `ExperimentalFlowManager` runtime):
    Thứ tự ưu tiên theo từng flow: `DB (nếu flow đã lưu trong DB) -> JSON legacy (bù cho flow thiếu trong DB) -> Default`.
    """
    base_root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
    target_db = Path(db_path) if db_path is not None else (
        DEFAULT_PAPER_DB_PATH if root_dir is None else (base_root / "data" / "paper_trading.sqlite3")
    )
    legacy_ov = _load_legacy_json_flow_overrides(base_root, config_paths=config_paths)
    db_ov = read_db_flow_overrides_readonly(target_db)
    return {**legacy_ov, **db_ov}


def resolve_effective_flow_configs(
    *,
    db_path: Path | None = None,
    root_dir: Path | None = None,
    config_paths: Sequence[Path] | None = None,
) -> list[ExperimentalFlowConfig]:
    """Trả về danh sách `ExperimentalFlowConfig` hiệu lực (100% Read-Only) khớp 1:1 với `ExperimentalFlowManager`."""
    overrides = load_all_flow_overrides(
        db_path=db_path,
        root_dir=root_dir,
        config_paths=config_paths,
    )
    return [_merge_flow_config(base_cfg, overrides.get(base_cfg.flow_id)) for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS]


def resolve_live_account(executor: Any) -> dict[str, Any]:
    """Lấy MỘT snapshot tài khoản MT5 (balance, equity, currency) dùng chung cho mọi flow Live.

    Không biến lỗi đọc tài khoản thành 0 hoặc số Paper: trả `ok=False` + `error`.
    """
    fail = {"ok": False, "balance": None, "equity": None, "currency": None}
    if executor is None:
        return {**fail, "error": "Chưa có Live executor"}
    snap_fn = getattr(executor, "live_account_snapshot", None)
    if callable(snap_fn):
        try:
            snap = snap_fn()
            if isinstance(snap, dict):
                return snap
        except Exception as exc:  # noqa: BLE001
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
    except Exception as exc:  # noqa: BLE001
        return {**fail, "error": f"Lỗi đọc tài khoản: {exc}"}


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
    macro_swing_left: int | None = None
    min_stretch_atr: float = 0.0
    max_macro_e21_overshoot_atr: float | None = None
    max_macro_e21_counter_atr: float | None = None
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
    london_ny_only: bool = False
    session_start_utc: int | None = None
    session_end_utc: int | None = None
    align_setup_bias: bool = False
    buffer_cap_atr: float | None = None
    sl_min_dist: float | None = None
    sl_max_dist: float | None = None
    max_sl_atr: float | None = None
    max_sl_chase_atr: float | None = None
    tp_floor: float | None = None
    tp_ceiling: float | None = None
    db_path: str = "data/xau_x6_paper_trading.sqlite3"
    initial_balance: float = 4000.0
    live_mode: bool = False

    def __post_init__(self) -> None:
        if self.poi_kind == "ema_pullback":
            self.align_setup_bias = True


DEFAULT_XAU_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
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
        sl_min_dist=10.0,
        sl_max_dist=22.0,
        tp_floor=15.0,
        tp_ceiling=34.0,
        db_path="data/xau_x4_paper_trading.sqlite3",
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
        displacement_mult=0.40,
        buffer_atr_mult=0.55,
        swing_left=2,
        primary_rr=1.40,
        max_mss_body_atr=3.00,
        london_ny_only=True,
        align_setup_bias=True,
        tp_floor=10.5,
        tp_ceiling=28.0,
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
)

DEFAULT_BTC_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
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
        buffer_cap_atr=0.85,
        sl_min_dist=420.0,
        sl_max_dist=1150.0,
        max_sl_atr=2.8,
        max_sl_chase_atr=4.5,
        tp_floor=700.0,
        tp_ceiling=1900.0,
        db_path="data/btc_b2_paper_trading.sqlite3",
        live_mode=False,
    ),
    ExperimentalFlowConfig(
        flow_id="B3",
        name="BTC B3: OB Breaker (9m/20m/4h)",
        poi_kind="breaker_ob",
        symbol="BTCUSDc",
        trigger_tf="9min",
        setup_tf="20min",
        macro_tf="4h",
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
        london_ny_only=False,
        align_setup_bias=False,
        buffer_cap_atr=0.85,
        sl_min_dist=420.0,
        sl_max_dist=1150.0,
        max_sl_atr=2.8,
        max_sl_chase_atr=4.5,
        tp_floor=700.0,
        tp_ceiling=1900.0,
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
        rsi_extreme_low=38.0,
        rsi_extreme_high=62.0,
        min_rsi_mid_cool=6.0,
        london_ny_only=False,
        align_setup_bias=False,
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
        buffer_cap_atr=0.85,
        sl_min_dist=420.0,
        sl_max_dist=1150.0,
        max_sl_atr=2.8,
        max_sl_chase_atr=3.4,
        tp_floor=620.0,
        tp_ceiling=1850.0,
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
        buffer_atr_mult=0.80,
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
        buffer_atr_mult=1.10,
        swing_left=2,
        primary_rr=1.35,
        min_penetration_atr=0.05,
        max_penetration_atr=0.90,
        min_wick_body_ratio=1.20,
        eqh_tolerance_atr=0.12,
        rsi_period=14,
        div_lookback_bars=60,
        min_rsi_diff=4.0,
        rsi_extreme_low=38.0,
        rsi_extreme_high=62.0,
        min_rsi_mid_cool=6.0,
        allow_double_sweep=True,
        london_ny_only=True,
        session_start_utc=6,
        session_end_utc=13,
        align_setup_bias=False,
        buffer_cap_atr=1.25,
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
)

DEFAULT_EUR_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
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
        flow_id="G2",
        name="GBP G2: Liquidity Breakout (15m/1h/4h · Âu–Mỹ)",
        poi_kind="liq_breakout",
        symbol="GBPUSDc",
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
)

XAU_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_XAU_FLOWS)
BTC_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_BTC_FLOWS)
USTEC_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_USTEC_FLOWS)
USOIL_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_USOIL_FLOWS)
EUR_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_EUR_FLOWS)
GBP_FLOW_IDS: frozenset[str] = frozenset(c.flow_id for c in DEFAULT_GBP_FLOWS)
DEFAULT_EXPERIMENTAL_FLOWS: tuple[ExperimentalFlowConfig, ...] = (
    *DEFAULT_XAU_FLOWS,
    *DEFAULT_BTC_FLOWS,
    *DEFAULT_USTEC_FLOWS,
    *DEFAULT_USOIL_FLOWS,
    *DEFAULT_EUR_FLOWS,
    *DEFAULT_GBP_FLOWS,
)


def in_session_window(
    hour_utc: int,
    *,
    london_ny_only: bool,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
) -> bool:
    """Kiểm tra giờ UTC [0..23] có nằm trong cửa sổ phiên giao dịch được cấu hình hay không."""
    if session_start_utc is not None and session_end_utc is not None:
        st = int(session_start_utc) % 24
        en = int(session_end_utc) % 24
        if st == en:
            return True
        if st < en:
            return st <= hour_utc < en
        return hour_utc >= st or hour_utc < en
    if london_ny_only:
        return LONDON_NY_SESSION_START_HOUR_UTC <= hour_utc < LONDON_NY_SESSION_END_HOUR_UTC
    return True


def session_window_label(
    *,
    london_ny_only: bool,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
) -> str:
    """Trả về chuỗi mô tả cửa sổ phiên UTC/VN đang áp dụng cho luồng."""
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
    ) -> None:
        self.config = config
        self.market_data = market_data
        self.settings = settings
        self.live_executor = live_executor
        self.journal_path = journal_path
        db_file = Path(config.db_path)
        if not db_file.is_absolute():
            db_file = ROOT_DIR / db_file
        lev = int(getattr(settings, "paper_leverage", 500) or 500)
        self.store = PaperStore(db_file)
        self.store.initialize(
            initial_balance=Decimal(str(config.initial_balance)),
            leverage=lev,
        )
        self.service = PaperTradingService(
            self.store,
            market_data,
            isolated_paper_label=config.flow_id,
        )
        self._last_trigger_at: pd.Timestamp | None = None
        self._bias: Bias | None = None
        self._setup_bias: Bias | None = None
        self._trigger_bias: Bias | None = None
        self._latest_status: str = "Đang chờ nến đóng..."
        self._last_error: str | None = None
        self._last_processed_tick_sig: tuple[int, Any, Any] | None = None
        self._latest_closed_frames: dict[str, pd.DataFrame] = {}
        self._pending_quote_retry_deadline_mono: float = 0.0
        self._pending_quote_retry_prev_ts: pd.Timestamp | None = None
        self._pending_quote_retry_bar_ts: pd.Timestamp | None = None
        self._pending_quote_retry_last_quote_msc: int = 0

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
        if self.config.min_opposing_htf_ob_room_r is not None and self.config.min_opposing_htf_ob_room_r > 0:
            tfs |= {"1h", "4h"}
        if self.config.htf_bias_tf and self.config.poi_kind == "liq_breakout":
            tfs.add(self.config.htf_bias_tf)
        return tfs

    def process_tick(self, quote: Quote) -> None:
        if not self.config.enabled:
            return
        if quote.symbol.strip().casefold() != self.config.symbol.strip().casefold():
            return
        if not self.config.live_mode:
            tick_sig = (int(quote.time_msc), quote.bid, quote.ask)
            if self._last_processed_tick_sig != tick_sig:
                self._last_processed_tick_sig = tick_sig
                try:
                    self.service.process_tick(quote)
                except Exception as exc:
                    logger.debug("[%s] process_tick paper_service error: %s", self.config.flow_id, exc)
        if self._pending_quote_retry_deadline_mono > 0.0:
            self._try_pending_quote_retry(quote)

    def _live_ready_pair(self, shared_account: dict[str, Any] | None = None) -> tuple[bool, str | None]:
        if self.live_executor is None:
            return False, None
        acct = shared_account if shared_account is not None else resolve_live_account(self.live_executor)
        if acct.get("ok"):
            return True, None
        return False, f"Không đọc được tài khoản MT5: {acct.get('error')}"

    def _in_allowed_session(self, hour_utc: int) -> bool:
        return in_session_window(
            hour_utc,
            london_ny_only=self.config.london_ny_only,
            session_start_utc=self.config.session_start_utc,
            session_end_utc=self.config.session_end_utc,
        )

    def _allowed_session_text(self) -> str:
        return session_window_label(
            london_ny_only=self.config.london_ny_only,
            session_start_utc=self.config.session_start_utc,
            session_end_utc=self.config.session_end_utc,
        )

    def has_open_position_for_mode(self, live_mode: bool) -> bool:
        """Kiểm tra luồng này có vị thế mở ở chế độ Paper (`live_mode=False`) hoặc Live MT5 (`live_mode=True`) hay không."""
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
        is_fresh_bar_close = abs((quote_utc - bar_close_utc).total_seconds()) <= 45.0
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

    def _compute_sl_tp(
        self,
        side: Bias,
        entry: Decimal,
        zone: SMCZone,
        trig_df: pd.DataFrame,
    ) -> tuple[Decimal, Decimal] | None:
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
        zone_w = float(zone.upper) - float(zone.lower)
        if not is_sfp and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * cur_atr:
            zone_anchor = Decimal(str(round(0.5 * (float(zone.lower) + float(zone.upper)), 6)))
        else:
            zone_anchor = Decimal(str(zone.lower if side == "buy" else zone.upper))
        zone_prot = zone_anchor - local_buffer if side == "buy" else zone_anchor + local_buffer

        if side == "buy":
            struct_ext = Decimal(str(float(recent["low"].min())))
            stop = struct_ext - local_buffer if is_sfp else min(struct_ext - local_buffer, zone_prot)
            raw_dist_f = float(entry - stop)
        else:
            struct_ext = Decimal(str(float(recent["high"].max())))
            stop = struct_ext + local_buffer if is_sfp else max(struct_ext + local_buffer, zone_prot)
            raw_dist_f = float(stop - entry)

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

        risk = abs(entry - stop)
        if risk <= 0:
            return None
        reward = risk * Decimal(str(self.config.primary_rr))
        tp_floor = Decimal(str(round(dyn_b["tp_floor"], 6)))
        tp_ceiling = Decimal(str(round(dyn_b["tp_ceiling"], 6)))
        reward = max(tp_floor, min(tp_ceiling, reward))
        target = entry + reward if side == "buy" else entry - reward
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
                # Fail-closed: luồng yêu cầu LIVE nhưng dịch vụ/MT5 chưa sẵn sàng -> BLOCKED, không âm thầm chạy Paper.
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
        self._bias = macro_bias
        self._setup_bias = determine_structure_bias(setup_df.tail(80).reset_index(drop=True), left=self.config.swing_left)
        self._trigger_bias = determine_structure_bias(trig_df.tail(80).reset_index(drop=True), left=self.config.swing_left)
        if self.config.poi_kind not in ("v_reversal_breakout", "swing_sweep_div") and macro_bias is None:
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
            and self.config.poi_kind not in ("v_reversal_breakout", "swing_sweep_div")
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

        if self.config.poi_kind == "sfp_sweep":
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

        if self.config.align_setup_bias and self._setup_bias != macro_bias:
            self._latest_status = (
                f"⏳ Chờ {self.config.setup_tf} ({(self._setup_bias or '-').upper()}) "
                f"đồng thuận {self.config.macro_tf} ({macro_bias.upper()})"
            )
            return

        if self.config.london_ny_only or (
            self.config.session_start_utc is not None and self.config.session_end_utc is not None
        ):
            trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=9))
            bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
            if not self._in_allowed_session(int(bar_close_utc.hour)):
                self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()}"
                return

        zones = detect_poi_zones_by_kind(setup_df, macro_bias, self.config.poi_kind, left=self.config.swing_left)
        if not zones:
            self._latest_status = f"🔍 Chưa có {self.config.poi_kind} ({macro_bias.upper()}) trên {self.config.setup_tf}"
            return

        setup_delta = TIMEFRAMES.get(self.config.setup_tf, pd.Timedelta(minutes=45))
        zone_ttl = setup_delta * max(1, int(self.config.zone_ttl_bars))
        valid_zones = [
            z for z in zones
            if pd.Timestamp(z.formed_at) + setup_delta <= latest_ts
            and (latest_ts - (pd.Timestamp(z.formed_at) + setup_delta)) <= zone_ttl
        ]
        if not valid_zones:
            self._latest_status = f"🔍 Chưa có {self.config.poi_kind} còn hạn"
            return

        # Loại bỏ triệt để mọi vùng đã bị bất kỳ nến Setup hoặc Trigger sau khi hình thành đóng cửa xuyên thủng
        setup_ts_arr = pd.to_datetime(setup_df["datetime"], utc=True)
        setup_cl_arr = setup_df["close"].to_numpy(float)
        trig_ts_arr = pd.to_datetime(trig_df["datetime"], utc=True)
        trig_cl_arr = trig_df["close"].to_numpy(float)

        def _is_zone_invalidated(cand_z: SMCZone) -> bool:
            z_ready = pd.to_datetime(cand_z.formed_at, utc=True) + setup_delta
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
        z_start = pd.Timestamp(z.formed_at) + setup_delta

        # Kiểm tra retest trong cửa sổ N nến trigger gần nhất
        recent = trig_df.tail(max(1, int(self.config.retest_window_bars)))
        retested = False
        for _, row in recent.iterrows():
            ts_r = pd.Timestamp(row["datetime"])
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

        self._execute_entry(
            side=z.side,
            zone=z,
            quote=quote,
            trig_df=trig_df,
            setup_df=setup_df,
            use_live=use_live,
            origin_tag=origin_tag,
            adjust_tp_barriers=True,
        )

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
        """Đánh giá mô hình Liquidity Sweep (SFP) clone từ Luồng 2 theo bộ khung & tham số riêng."""
        c_last_price = float(trig_df.iloc[-1]["close"])
        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=3))
        confirmation_close = latest_ts + trig_delta
        ext_pools = liquidity_context.get_external_liquidity_pools(self.config.symbol, htf_frame=setup_df)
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
        """Trend Continuation EMA21 Pullback: Setup & Macro đồng thuận + giá hồi nông chạm EMA21 trên Trigger."""
        if self._setup_bias != macro_bias:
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
        if not self._in_allowed_session(int(bar_close_utc.hour)):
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
        """Range Breakout: Phá biên N nến gần nhất thuận Macro Bias trong phiên Âu–Mỹ."""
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
        if not self._in_allowed_session(int(bar_close_utc.hour)):
            self._latest_status = f"🌙 Chờ phiên {self._allowed_session_text()} | Box {lb} nến [{lo_box:.2f}–{hi_box:.2f}]"
            return

        cur_atr = float(atr(trig_df, period=14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            return

        row = trig_df.iloc[-1]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        prev_c = float(trig_df.iloc[-2]["close"])
        body = abs(c - o)

        if macro_bias == "buy":
            sig_ok = (
                prev_c <= hi_box
                and c > hi_box
                and (c - hi_box) <= self.config.max_chase_atr * cur_atr
                and body >= self.config.displacement_mult * cur_atr
            )
            target_edge = hi_box
        else:
            sig_ok = (
                prev_c >= lo_box
                and c < lo_box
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
        """V-Reversal Breakout: Setup TF đảo CHoCH ngược Macro TF (đang trễ pha) + lấy lại EMA21 + phá nền Trigger."""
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
        if not self._in_allowed_session(int(bar_close_utc.hour)):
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
                and (c - hi_box) <= self.config.max_chase_atr * cur_atr
                and body >= self.config.displacement_mult * cur_atr
            )
            target_edge = hi_box
        else:
            sig_ok = (
                prev_c >= lo_box
                and c < lo_box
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
        latest_ts: pd.Timestamp,
        allow_open: bool,
        use_live: bool,
        origin_tag: str,
    ) -> None:
        """Intact Swing-Sweep + Causal Wilder RSI-Extreme Divergence (0 lookahead)."""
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
        if not self._in_allowed_session(int(bar_close_utc.hour)):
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

        # Chỉ quét các swing pivot đã xác nhận hoàn toàn trước nến i (p1 + sw < i) -> 0 lookahead
        p_end = i - (sw + 1)
        p_start = max(rsi_p + 1, i - div_lb)
        if p_end <= p_start:
            return

        cand_side: Bias | None = None
        swept_p1: int | None = None
        swept_px = 0.0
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
                    cand_side = "buy"
                    swept_p1 = int(p1)
                    swept_px = pl
                    break

        if cand_side is None and sw_w > 0 and (sw_w / body >= min_wick or sw_w / rng >= 0.35):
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
                    cand_side = "sell"
                    swept_p1 = int(p1)
                    swept_px = ph
                    break

        if cand_side is None or swept_p1 is None:
            self._latest_status = (
                f"👀 Rình quét Intact Swing ({self.config.trigger_tf}, left={sw}) + phân kỳ RSI({rsi_p})"
            )
            return

        rsi_p1 = float(r_a[swept_p1])
        rsi_cur = float(r_a[i])
        if cand_side == "buy":
            div_ok = (rsi_cur > rsi_p1 + min_rsi_diff) and (rsi_p1 <= ext_lo)
        else:
            div_ok = (rsi_cur < rsi_p1 - min_rsi_diff) and (rsi_p1 >= ext_hi)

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
        htf_tf = self.config.htf_bias_tf
        if htf_tf:
            htf_df = (self._latest_closed_frames or {}).get(htf_tf, pd.DataFrame())
            if htf_df is None or len(htf_df) < 12:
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

        trig_delta = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=15))
        bar_close_utc = pd.to_datetime(latest_ts, utc=True) + trig_delta
        if not self._in_allowed_session(int(bar_close_utc.hour)):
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

        # Chốt 1: Anti-Climax Stretch — chặn đu sóng kiệt sức khi giá đã dãn quá xa EMA21 của khung Setup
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

        # Chốt 2: Pool Cooldown — không đâm lại mỏ vừa bị cắn SL trong N giờ gần nhất (bền vững qua restart nhờ đọc SQLite)
        recent_sl_entries: list[float] = []
        pool_cd_h = float(self.config.failed_pool_cooldown_hours or 0.0)
        if pool_cd_h > 0:
            now_ref_msc = int(bar_close_utc.timestamp() * 1000)
            since_cd_msc = max(0, now_ref_msc - int(pool_cd_h * 3_600_000))
            active_store = (
                getattr(self.live_executor, "store", None)
                if (use_live and self.live_executor is not None)
                else self.store
            )
            if active_store is not None and hasattr(active_store, "get_history_closed_since"):
                sym_cf = self.config.symbol.strip().casefold()
                for tr_prev in active_store.get_history_closed_since(since_cd_msc):
                    if tr_prev.position.symbol.strip().casefold() != sym_cf:
                        continue
                    if tr_prev.position.side != macro_bias:
                        continue
                    if use_live and hasattr(active_store, "get_position_owner"):
                        owner_info = active_store.get_position_owner(tr_prev.position.position_id)
                        if owner_info and str(owner_info[0] or "").strip().lower() != origin_tag.lower():
                            continue
                    if float(tr_prev.realized_pnl) < 0 and "stop_loss" in str(tr_prev.reason or "").lower():
                        recent_sl_entries.append(float(tr_prev.position.entry_price))

        s_sub = setup_df.tail(120).reset_index(drop=True)
        m_sub = macro_df.tail(80).reset_index(drop=True)
        t_sub = trig_df.tail(141).reset_index(drop=True)
        ext_pools = liquidity_context.get_external_liquidity_pools(self.config.symbol, htf_frame=s_sub)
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
        if not self._in_allowed_session(int(bar_close_utc.hour)):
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
        o, h, l, c = float(o_arr[i]), float(h_arr[i]), float(l_arr[i]), float(c_arr[i])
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
                # Chỉ lấy nhịp bounce đầu tiên của mỗi cú phá mỏ (100% phi trạng thái / chống vào lặp khi restart)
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
    ) -> None:
        """Kiểm tra giờ giao phiên, tính SL/TP (kèm HTF TP barrier nếu bật) và vào lệnh Paper/Live."""
        bar_iso = pd.Timestamp(trig_df.iloc[-1]["datetime"]).isoformat() if not trig_df.empty else None
        mode_tag = self._execution_mode_tag(use_live)
        quote_utc = pd.to_datetime(quote.time_msc, unit="ms", utc=True)
        hr_u, mn_u = int(quote_utc.hour), int(quote_utc.minute)
        in_rollover = hr_u >= DEAD_ROLLOVER_START_HOUR_UTC or (
            hr_u == DEAD_ROLLOVER_END_HOUR_UTC and mn_u < DEAD_ROLLOVER_END_MINUTE_UTC
        )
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
                },
            )
            return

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
                    },
                )
                return

        entry = entry_price(side, quote)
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
                },
            )
            return
        stop, target = sl_tp
        cand_risk = abs(entry - stop)
        if self.config.poi_kind in ("liq_breakout", "liq_flip_retest") and cand_risk > 0:
            wall_reason = liquidity_context.check_htf_wall_room_gate(
                self.config.symbol,
                side,
                entry,
                cand_risk,
                min_room_rr=Decimal("0.8"),
                htf_frame=setup_df,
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
                    },
                )
                return

        if (
            cand_risk > 0
            and self.config.min_opposing_htf_ob_room_r is not None
            and self.config.min_opposing_htf_ob_room_r > 0
        ):
            trig_dt = TIMEFRAMES.get(self.config.trigger_tf, pd.Timedelta(minutes=5))
            ref_close_utc = max(
                quote_utc,
                pd.to_datetime(trig_df.iloc[-1]["datetime"], utc=True) + trig_dt,
            ) if not trig_df.empty else quote_utc
            entry_f = float(entry)
            risk_f = float(cand_risk)

            def _causal_htf(tf_key: str) -> pd.DataFrame:
                raw_h = self._latest_closed_frames.get(tf_key)
                if raw_h is None or raw_h.empty:
                    if tf_key == self.config.macro_tf and not trig_df.empty:
                        raw_h = self._latest_closed_frames.get(self.config.macro_tf, pd.DataFrame())
                    else:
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
                for ob_z in find_order_blocks(sub_ob, opp_side, left=2):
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
                            },
                        )
                        return

        trig_atr_val: float | None = None
        if len(trig_df) >= 14:
            try:
                raw_atr = float(atr(trig_df, period=14).iloc[-1])
                if math.isfinite(raw_atr) and raw_atr > 0:
                    trig_atr_val = raw_atr
            except Exception:
                trig_atr_val = None

        if adjust_tp_barriers and trig_atr_val is not None:
            try:
                cand_risk = abs(entry - stop)
                if cand_risk > 0:
                    target = liquidity_context.adjust_tp_for_htf_barriers(
                        self.config.symbol,
                        side,
                        entry,
                        target,
                        trig_atr_val,
                        min_reward=cand_risk * Decimal("1.2"),
                        htf_frame=setup_df,
                    )
            except Exception as exc:
                logger.debug("[%s] adjust_tp_for_htf_barriers error: %s", self.config.flow_id, exc)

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
        wins = sum(1 for t in history if t.realized_pnl > 0)
        losses = sum(1 for t in history if t.realized_pnl < 0)
        realized = sum((float(t.realized_pnl) for t in history), 0.0)
        rprof = get_risk_profile(self.config.symbol)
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
            "flow_id": self.config.flow_id,
            "name": self.config.name,
            "poi_kind": self.config.poi_kind,
            "symbol": self.config.symbol,
            "enabled": self.config.enabled,
            "trigger_tf": self.config.trigger_tf,
            "setup_tf": self.config.setup_tf,
            "macro_tf": self.config.macro_tf,
            "displacement_mult": self.config.displacement_mult,
            "buffer_atr_mult": self.config.buffer_atr_mult,
            "swing_left": self.config.swing_left,
            "primary_rr": self.config.primary_rr,
            "max_chase_atr": self.config.max_chase_atr,
            "max_mss_body_atr": self.config.max_mss_body_atr,
            "zone_ttl_bars": self.config.zone_ttl_bars,
            "retest_window_bars": self.config.retest_window_bars,
            "min_penetration_atr": self.config.min_penetration_atr,
            "max_penetration_atr": self.config.max_penetration_atr,
            "min_wick_body_ratio": self.config.min_wick_body_ratio,
            "min_body_ratio": self.config.min_body_ratio,
            "retest_tol_atr": self.config.retest_tol_atr,
            "eqh_tolerance_atr": self.config.eqh_tolerance_atr,
            "allow_counter_setup": self.config.allow_counter_setup,
            "min_pool_score": self.config.min_pool_score,
            "exclude_htf_swing": self.config.exclude_htf_swing,
            "breakout_lookback": self.config.breakout_lookback,
            "macro_swing_left": self.config.macro_swing_left,
            "min_stretch_atr": self.config.min_stretch_atr,
            "max_macro_e21_overshoot_atr": self.config.max_macro_e21_overshoot_atr,
            "max_macro_e21_counter_atr": self.config.max_macro_e21_counter_atr,
            "max_setup_e21_stretch_atr": self.config.max_setup_e21_stretch_atr,
            "failed_pool_cooldown_hours": self.config.failed_pool_cooldown_hours,
            "min_opposing_htf_ob_room_r": self.config.min_opposing_htf_ob_room_r,
            "htf_bias_tf": self.config.htf_bias_tf,
            "rsi_period": self.config.rsi_period,
            "div_lookback_bars": self.config.div_lookback_bars,
            "min_rsi_diff": self.config.min_rsi_diff,
            "rsi_extreme_low": self.config.rsi_extreme_low,
            "rsi_extreme_high": self.config.rsi_extreme_high,
            "min_rsi_mid_cool": self.config.min_rsi_mid_cool,
            "allow_double_sweep": bool(self.config.allow_double_sweep),
            "london_ny_only": self.config.london_ny_only,
            "session_start_utc": self.config.session_start_utc,
            "session_end_utc": self.config.session_end_utc,
            "session_window_label": self._allowed_session_text(),
            "align_setup_bias": self.config.align_setup_bias,
            "buffer_cap_atr": self.config.buffer_cap_atr,
            "sl_min_dist": self.config.sl_min_dist,
            "sl_max_dist": self.config.sl_max_dist,
            "max_sl_atr": self.config.max_sl_atr,
            "max_sl_chase_atr": self.config.max_sl_chase_atr,
            "tp_floor": self.config.tp_floor,
            "tp_ceiling": self.config.tp_ceiling,
            "db_path": self.config.db_path,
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
                    else (MAX_SL_ATR_L2 if self.config.poi_kind in ("sfp_sweep", "swing_sweep_div") else MAX_SL_ATR_L1)
                ),
                "max_sl_chase_atr": float(
                    self.config.max_sl_chase_atr
                    if self.config.max_sl_chase_atr is not None
                    else (MAX_SL_CHASE_ATR_L2 if self.config.poi_kind in ("sfp_sweep", "swing_sweep_div") else MAX_SL_CHASE_ATR_L1)
                ),
                "us_session_hours_utc": f"{US_SESSION_HOURS_UTC[0]:02d}:00-{US_SESSION_HOURS_UTC[1]:02d}:00 UTC",
                "london_ny_session_utc": self._allowed_session_text(),
                "us_session_max_sl_mult": float(US_SESSION_MAX_SL_MULT),
                "dead_rollover_utc": f"{DEAD_ROLLOVER_START_HOUR_UTC:02d}:00-{DEAD_ROLLOVER_END_HOUR_UTC:02d}:{DEAD_ROLLOVER_END_MINUTE_UTC:02d} UTC",
                "antitrap_shield": False,
                "news_blackout": bool(use_live),
            },
            "bias": self._bias,
            "macro_bias": self._bias,
            "setup_bias": self._setup_bias,
            "trigger_bias": self._trigger_bias,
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
            "account_currency": account.get("currency") if use_live else None,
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
                    "symbol": t.position.symbol,
                    "side": t.position.side,
                    "entry_price": str(t.position.entry_price),
                    "exit_price": str(t.exit_price),
                    "reason": t.reason,
                    "realized_pnl": float(t.realized_pnl),
                    "closed_at_msc": t.closed_at_msc,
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
    ) -> None:
        self.market_data = market_data
        self.settings = settings
        self._single_custom_config = config_path is not None and btc_config_path is None
        self.config_path = config_path or EXPERIMENTAL_CONFIG_PATH
        self.btc_config_path = btc_config_path or BTC_FLOWS_CONFIG_PATH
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
            config_path is not None and config_path.resolve() != EXPERIMENTAL_CONFIG_PATH.resolve()
        ) or (
            btc_config_path is not None and btc_config_path.resolve() != BTC_FLOWS_CONFIG_PATH.resolve()
        ):
            base_dir = config_path.parent if config_path is not None else btc_config_path.parent  # type: ignore[union-attr]
            self.journal_path = base_dir / "live_journal.jsonl"
        else:
            self.journal_path = None
        self._last_config_mtime: tuple[float, float, float] = (-1.0, -1.0, -1.0)
        self._last_db_version: tuple[int, int] = (0, 0)
        self.runners: dict[str, ExperimentalFlowRunner] = {}

        if self._use_db_config and self.config_store is not None:
            self.config_store.initialize()
            db_overrides = self.config_store.get_experimental_flow_configs()
            missing_bases = [b for b in DEFAULT_EXPERIMENTAL_FLOWS if b.flow_id not in db_overrides]
            if missing_bases:
                legacy_ov = _load_legacy_json_flow_overrides(
                    config_paths=(self.config_path, self.btc_config_path, self.extra_config_path)
                )
                seed_payload = {
                    b.flow_id: asdict(_merge_flow_config(b, legacy_ov.get(b.flow_id)))
                    for b in missing_bases
                }
                self.config_store.save_all_experimental_flow_configs(seed_payload)
                db_overrides = self.config_store.get_experimental_flow_configs()
            overrides = db_overrides
            self._last_db_version = self.config_store.get_experimental_flow_configs_version()
        else:
            self._last_config_mtime = self._current_mtimes()
            overrides = self._load_overrides()

        for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
            merged = _merge_flow_config(base_cfg, overrides.get(base_cfg.flow_id))
            self.runners[merged.flow_id] = ExperimentalFlowRunner(
                merged,
                market_data,
                settings,
                live_executor=live_executor,
                journal_path=self.journal_path,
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

    def process_tick(self, quote: Quote) -> None:
        for runner in self.runners.values():
            try:
                runner.process_tick(quote)
            except Exception as exc:  # noqa: BLE001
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

    def close_position(self, flow_id: str, position_id: str) -> Any:
        fid = flow_id.strip().upper()
        if fid not in self.runners:
            raise ValueError(f"Không tìm thấy luồng thử nghiệm {fid!r}.")
        runner = self.runners[fid]
        if runner.config.live_mode and runner.live_executor is not None:
            pid_str = str(position_id).strip()
            expected_origin = f"auto_{fid.lower()}"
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
            if pos_sym.casefold() != runner.config.symbol.strip().casefold() or pos_origin != expected_origin:
                raise PermissionError(
                    f"{fid}: Từ chối đóng vị thế #{pid_str} (symbol={pos_sym}, origin={pos_origin!r}) "
                    f"— chỉ được đóng lệnh của {runner.config.symbol} ({expected_origin})."
                )
            return runner.live_executor.close_position(position_id)
        return runner.service.close_position(position_id)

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

    def _save_overrides(self) -> None:
        if self._use_db_config and self.config_store is not None:
            payload = {fid: asdict(r.config) for fid, r in self.runners.items()}
            self.config_store.save_all_experimental_flow_configs(payload)
            self._last_db_version = self.config_store.get_experimental_flow_configs_version()
            return
        self.config_path.parent.mkdir(parents=True, exist_ok=True)
        if self._single_custom_config:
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
                runner.config = new_cfg
                changed = True
        return changed

    def sync_from_disk_if_changed(self) -> bool:
        """Tự động nạp lại cấu hình từ SQLite (chế độ chuẩn) hoặc file JSON (test) khi có thay đổi."""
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
            if mtimes == (-1.0, -1.0) or mtimes == self._last_config_mtime:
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
            except Exception as exc:  # noqa: BLE001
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
        if "macro_swing_left" in updates:
            msw = updates.get("macro_swing_left")
            draft.macro_swing_left = max(1, int(msw)) if msw is not None else None
        if (v := _pos_float("min_stretch_atr", 2, allow_zero=True)) is not None:
            draft.min_stretch_atr = v
        if updates.get("clear_max_macro_e21_overshoot_atr"):
            draft.max_macro_e21_overshoot_atr = None
        elif (v := _pos_float("max_macro_e21_overshoot_atr", 2, allow_zero=True)) is not None:
            draft.max_macro_e21_overshoot_atr = v
        if updates.get("clear_max_macro_e21_counter_atr"):
            draft.max_macro_e21_counter_atr = None
        elif (v := _pos_float("max_macro_e21_counter_atr", 2, allow_zero=True)) is not None:
            draft.max_macro_e21_counter_atr = v
        if updates.get("clear_max_setup_e21_stretch_atr"):
            draft.max_setup_e21_stretch_atr = None
        elif (v := _pos_float("max_setup_e21_stretch_atr", 2, allow_zero=True)) is not None:
            draft.max_setup_e21_stretch_atr = v
        if (v := _pos_float("failed_pool_cooldown_hours", 2, allow_zero=True)) is not None:
            draft.failed_pool_cooldown_hours = v
        if updates.get("clear_min_opposing_htf_ob_room_r"):
            draft.min_opposing_htf_ob_room_r = None
        elif (v := _pos_float("min_opposing_htf_ob_room_r", 2, allow_zero=True)) is not None:
            draft.min_opposing_htf_ob_room_r = v if v > 0 else None
        if updates.get("clear_htf_bias_tf"):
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
        if updates.get("london_ny_only") is not None:
            draft.london_ny_only = bool(updates["london_ny_only"])
        for sess_fld in ("session_start_utc", "session_end_utc"):
            if updates.get(f"clear_{sess_fld}"):
                setattr(draft, sess_fld, None)
            elif sess_fld in updates and updates[sess_fld] is not None:
                try:
                    h_val = int(updates[sess_fld])
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"{fid}: {sess_fld} phải là số nguyên 0..23.") from exc
                if not (0 <= h_val <= 23):
                    raise ValueError(f"{fid}: {sess_fld} phải nằm trong [0..23].")
                setattr(draft, sess_fld, h_val)
        if updates.get("align_setup_bias") is not None:
            next_align = bool(updates["align_setup_bias"])
            if draft.poi_kind == "ema_pullback" and not next_align:
                raise ValueError(
                    f"{fid}: Luồng ema_pullback bắt buộc đồng thuận Setup == Macro (align_setup_bias=True)."
                )
            draft.align_setup_bias = next_align
        for opt_fld in (
            "buffer_cap_atr",
            "sl_min_dist",
            "sl_max_dist",
            "max_sl_atr",
            "max_sl_chase_atr",
            "tp_floor",
            "tp_ceiling",
        ):
            if updates.get(f"clear_{opt_fld}"):
                setattr(draft, opt_fld, None)
            elif opt_fld in updates and updates[opt_fld] is not None:
                val = _pos_float(opt_fld, 4 if opt_fld not in ("max_sl_atr", "max_sl_chase_atr") else 2)
                setattr(draft, opt_fld, val)

        rprof_exp = get_risk_profile(draft.symbol)
        eff_sl_min = draft.sl_min_dist if draft.sl_min_dist is not None else float(rprof_exp.abs_min_dist)
        eff_sl_max = draft.sl_max_dist if draft.sl_max_dist is not None else float(rprof_exp.max_dist)
        if eff_sl_min > eff_sl_max:
            raise ValueError(f"{fid}: sl_min_dist ({eff_sl_min}) không được lớn hơn sl_max_dist ({eff_sl_max}).")
        eff_tp_floor = draft.tp_floor if draft.tp_floor is not None else float(rprof_exp.tp_floor)
        eff_tp_ceil = draft.tp_ceiling if draft.tp_ceiling is not None else float(rprof_exp.tp_ceiling)
        if eff_tp_floor > eff_tp_ceil:
            raise ValueError(f"{fid}: tp_floor ({eff_tp_floor}) không được lớn hơn tp_ceiling ({eff_tp_ceil}).")
        is_sfp_like = draft.poi_kind in ("sfp_sweep", "swing_sweep_div")
        eff_sl_atr = draft.max_sl_atr if draft.max_sl_atr is not None else float(MAX_SL_ATR_L2 if is_sfp_like else MAX_SL_ATR_L1)
        eff_chase_atr = draft.max_sl_chase_atr if draft.max_sl_chase_atr is not None else float(MAX_SL_CHASE_ATR_L2 if is_sfp_like else MAX_SL_CHASE_ATR_L1)
        if eff_sl_atr > eff_chase_atr:
            raise ValueError(f"{fid}: max_sl_atr ({eff_sl_atr}) không được lớn hơn max_sl_chase_atr ({eff_chase_atr}).")

        # Chỉ commit đồng bộ vào runtime + đĩa sau khi TOÀN BỘ kiểm định hợp lệ.
        runner.config = draft
        runner._last_trigger_at = None
        runner._clear_pending_quote_retry()
        self._save_overrides()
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
            shared_live_ctx = {
                "account": account,
                "all_open": all_open,
                "all_hist": all_hist,
                "origins_map": origins_map,
            }
        return {
            "flows": [r.snapshot(shared_live_ctx=shared_live_ctx) for r in self.runners.values()],
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }
