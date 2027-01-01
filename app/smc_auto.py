from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import logging
import math
import time as _time
from typing import Any, Literal, Protocol
from zoneinfo import ZoneInfo

import pandas as pd

logger = logging.getLogger(__name__)

from .config import Settings
from .configs import (
    DAILY_LOSS_FRACTION,
    DEAD_ROLLOVER_END_HOUR_UTC,
    DEAD_ROLLOVER_END_MINUTE_UTC,
    DEAD_ROLLOVER_START_HOUR_UTC,
    EFFECTIVE_BUFFER_CAP_ATR,
    ENABLE_LUONG_2,
    FLOW_PAPER_INITIAL_BALANCE,
    HIGH_CONVICTION_L2_SCORE,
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
    L2_PAPER_MODE,
    LIVE_SFP_TRIGGER,
    LIVE_SYMBOLS,
    LONDON_NY_SESSION_END_HOUR_UTC,
    LONDON_NY_SESSION_START_HOUR_UTC,
    MAX_OPPOSING_RR,
    MAX_QUOTE_AGE_SECONDS,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    MIN_OPPOSING_RR,
    MIN_SWEEP_PENETRATION_ATR,
    PRIMARY_RR,
    QUOTE_FRESHNESS_RETRY_SECONDS,
    THICK_ZONE_CE_THRESHOLD_ATR,
    TIMEFRAME_PRESETS,
    US_SESSION_HOURS_UTC,
    US_SESSION_MAX_SL_MULT,
    core_slot_flow_id,
    core_slot_matching_origins,
    core_slot_primary_origin,
    get_plan_profile,
    get_risk_profile,
    get_symbol_profile,
    is_forex_l2_only_symbol,
    resolve_dynamic_sl_tp_bounds,
    risk_profiles,
)
from . import liquidity_context
from .execution_mode import BLOCKED, LIVE_NOT_RUNNING_REASON, compute_effective_mode
from . import tuning_journal
from .indicators import atr, resample_ticks
from .liquidity import build_pools_for_frame
from .market_data import HistoryUnavailableError, MT5MarketDataService
from .models import LiquidityPool, Zone
from .paper_store import PaperAutoState, PaperStore
from .paper_trading import PaperPosition, Quote, Side, entry_price
from .parquet_store import ParquetTickStore, downsample_per_second_extremes
from .ohlcv_store import ParquetOHLCVStore
from .smc_risk import get_current_session_checkpoint
from .smc_data_quality import filter_strategy_bars, _TIMEFRAME_MIN_CLEAN
from .smc_strategy import (
    Bias,
    EnrichedPOI,
    SMCZone,
    allowed_l1_zone_kinds,
    analyze_market_context,
    check_smart_antitrap_shield,
    confirmed_swings,
    determine_structure_bias,
    evaluate_flow_context_gate,
    find_institutional_pois,
    find_order_blocks,
    has_mss_displacement,
    check_sfp_sweep_trigger,
    find_standalone_sfp_sweep,
)
from .symbol_specs import CENT_SYMBOL_SPECS


AutoStrategyMode = Literal["smc"]

HCM = ZoneInfo("Asia/Ho_Chi_Minh")
TIMEFRAMES = {
    "1min": pd.Timedelta(minutes=1),
    "2min": pd.Timedelta(minutes=2),
    "3min": pd.Timedelta(minutes=3),
    "4min": pd.Timedelta(minutes=4),
    "5min": pd.Timedelta(minutes=5),
    "6min": pd.Timedelta(minutes=6),
    "9min": pd.Timedelta(minutes=9),
    "10min": pd.Timedelta(minutes=10),
    "12min": pd.Timedelta(minutes=12),
    "15min": pd.Timedelta(minutes=15),
    "20min": pd.Timedelta(minutes=20),
    "30min": pd.Timedelta(minutes=30),
    "45min": pd.Timedelta(minutes=45),
    "1h": pd.Timedelta(hours=1),
    "2h": pd.Timedelta(hours=2),
    "3h": pd.Timedelta(hours=3),
    "4h": pd.Timedelta(hours=4),
    "6h": pd.Timedelta(hours=6),
    "8h": pd.Timedelta(hours=8),
    "12h": pd.Timedelta(hours=12),
    "1d": pd.Timedelta(days=1),
    "1w": pd.Timedelta(days=7),
    "1M": pd.Timedelta(days=30),
}


@dataclass(frozen=True)
class AutoTradingStatus:
    mode: Literal["off", "running", "paused", "blocked"]
    symbol: str
    bias: Bias | None
    setup_stage: str
    day_pnl: Decimal | None
    daily_loss_limit: Decimal | None
    entry_block_reason: str | None
    history_state: Literal["checking", "backfilling", "ready", "unavailable"]
    history_attempt: int
    history_progress: str | None
    history_error: str | None
    strategy_mode: AutoStrategyMode = "smc"
    local_bias: Bias | None = None
    advisory_h4_bias: Bias | None = None
    advisory_h1_bias: Bias | None = None
    latest_gate: dict[str, object] | None = None
    cycle_snapshot: dict[str, object] | None = None
    fills_per_hour: int = 0
    cycles_per_hour: int = 0
    funnel_counts: dict[str, int] | None = None
    diagnostics: tuple[dict[str, object], ...] = ()
    timeframe_preset: str = "3m_9m_1h"
    timeframe_preset_label: str = "3m - 9m - 1h (Medium Scalp - Mặc định)"
    trigger_tf: str = "3min"
    setup_tf: str = "9min"
    macro_tf: str = "1h"
    available_timeframe_presets: dict[str, str] | None = None
    available_timeframes: tuple[str, ...] = ()
    displacement_mult: float = 0.5
    trigger_atr: float | None = None
    setup_atr: float | None = None
    displacement_threshold: float | None = None
    sfp_status: str | None = None
    poi_status: str | None = None
    bypass_daily_loss: bool = False
    buffer_atr_mult: float = 0.8
    swing_left: int = 2
    primary_rr: float = PRIMARY_RR
    max_chase_atr: float = L1_MAX_CHASE_ATR
    max_mss_body_atr: float = L1_MAX_MSS_BODY_ATR
    max_penetration_atr: float = 1.0
    min_wick_body_ratio: float = 1.2
    eqh_tolerance_atr: float = 0.12
    l2_enabled: bool = True
    l2_timeframe_preset: str = "3m_9m_1h"
    l2_trigger_tf: str = "3min"
    l2_setup_tf: str = "9min"
    l2_macro_tf: str = "1h"
    l2_buffer_atr_mult: float = 0.8
    l2_swing_left: int = 2
    l2_min_penetration_atr: float = MIN_SWEEP_PENETRATION_ATR
    l2_primary_rr: float = PRIMARY_RR
    l2_min_opposing_rr: float = MIN_OPPOSING_RR
    l2_max_opposing_rr: float = MAX_OPPOSING_RR
    l2_min_pool_score: float | None = None
    l2_allow_counter_setup: bool | None = None
    l2_bias: Bias | None = None
    l1_live_mode: bool = False
    l2_live_mode: bool = False
    enabled: bool = True
    paused: bool = False
    l1_sl_min_dist: float | None = None
    l1_sl_max_dist: float | None = None
    l1_tp_floor: float | None = None
    l1_tp_ceiling: float | None = None
    l1_max_sl_atr: float | None = None
    l1_max_sl_chase_atr: float | None = None
    l1_ob_only: bool | None = None
    l1_align_setup: bool | None = None
    l1_london_ny_only: bool | None = None
    l2_sl_min_dist: float | None = None
    l2_sl_max_dist: float | None = None
    l2_tp_floor: float | None = None
    l2_tp_ceiling: float | None = None
    l2_max_sl_atr: float | None = None
    l2_max_sl_chase_atr: float | None = None
    l2_exclude_htf_swing: bool | None = None
    trading_params: dict[str, object] | None = None
    l1_execution_mode: str = "paper"
    l1_effective_mode: str = "PAPER"
    l1_mode_reason: str | None = None
    l2_execution_mode: str = "paper"
    l2_effective_mode: str = "PAPER"
    l2_mode_reason: str | None = None


@dataclass(frozen=True)
class _HistoryWarmupStatus:
    state: Literal["checking", "backfilling", "ready", "unavailable"]
    attempt: int = 0
    progress: str | None = None
    error: str | None = None


class AutoPaperExecutor(Protocol):
    @property
    def selected_symbol(self) -> str: ...

    def current_equity(self) -> Decimal: ...

    def equity_at(self, timestamp_msc: int) -> Decimal: ...

    def open_position_with_risk(
        self,
        symbol: str,
        side: Side,
        stop_loss: Decimal,
        take_profit: Decimal,
    ) -> PaperPosition: ...


@dataclass
class _PendingSetup:
    zone: SMCZone
    stage: Literal["candidate", "retest"]
    retest_at: pd.Timestamp | None = None
    has_ob_fvg_overlap: bool = False
    dr_pos: float = 0.5


class SMCAutoEngine:
    def __init__(
        self,
        store: PaperStore,
        market_data: MT5MarketDataService,
        settings: Settings,
        executor: AutoPaperExecutor,
        symbol: str | None = None,
        l1_executor: AutoPaperExecutor | None = None,
        l1_store: PaperStore | None = None,
        l2_executor: AutoPaperExecutor | None = None,
        l2_store: PaperStore | None = None,
        experimental_flows: Any | None = None,
        boss_flow: Any | None = None,
    ) -> None:
        self.store = store
        self.market_data = market_data
        self.settings = settings
        self.executor = executor
        self._l1_executor = l1_executor
        self._l1_store = l1_store
        self._l2_executor = l2_executor
        self._l2_store = l2_store
        self._experimental_flows = experimental_flows
        self._boss_flow = boss_flow
        self._live_blocked_reason: str | None = None
        self.symbol = (symbol or getattr(executor, "selected_symbol", "BTCUSDc")).strip()
        self._ticks = pd.DataFrame()
        self._last_resample_time_msc: int | None = None
        self._frames: dict[str, pd.DataFrame] = {}
        self._last_closed_at: dict[str, pd.Timestamp] = {}
        self._cold_tf_heal_attempt_mono: dict[str, float] = {}
        self._prev_active_timeframes: set[str] = set()
        self._bias: Bias | None = None
        self._setup: _PendingSetup | None = None
        self._setup_stack: list[_PendingSetup] = []
        self._enabled = False
        self._paused = False
        self._initialized = False
        self._history_ready = False
        self._history_error: str | None = None
        self._history_status: dict[str, _HistoryWarmupStatus] = {}
        self._rates_synced: bool = False
        self._history_tasks: dict[str, asyncio.Task[None]] = {}
        self._history_loop: asyncio.AbstractEventLoop | None = None
        self._last_quote: Quote | None = None
        self._baseline_date: str | None = None
        self._baseline_equity: Decimal | None = None
        self._entry_block_reason: str | None = None
        self._ready_to_open: tuple[Bias, Decimal, Decimal] | None = None
        self._ready_deadline_mono: float = 0.0
        self._ready_stale_logged: bool = False
        self._pending_l1_setup: _PendingSetup | None = None
        self._l1_ready_to_open: tuple[Bias, Decimal, Decimal] | None = None
        self._l1_ready_deadline_mono: float = 0.0
        self._l1_ready_stale_logged: bool = False
        self._l1_ready_ctx: dict[str, object] | None = None
        self._l1_pending_setup: _PendingSetup | None = None
        self._l1_entry_block_reason: str | None = None
        self._l2_ready_to_open: tuple[Bias, Decimal, Decimal] | None = None
        self._l2_ready_deadline_mono: float = 0.0
        self._l2_ready_stale_logged: bool = False
        self._l2_ready_ctx: dict[str, object] | None = None
        self._l2_entry_block_reason: str | None = None
        self._l2_live_ready_to_open: tuple[Bias, Decimal, Decimal] | None = None
        self._l2_live_ready_deadline_mono: float = 0.0
        self._l2_live_ready_stale_logged: bool = False
        self._l2_live_ready_ctx: dict[str, object] | None = None
        _sym_prof_init = get_symbol_profile(self.symbol)
        self._l1_live_mode: bool = bool(getattr(_sym_prof_init, "l1_live_mode", False))
        self._l2_live_mode: bool = bool(getattr(_sym_prof_init, "l2_live_mode", False))
        self._primary_rr_override: float | None = None
        self._max_chase_atr_override: float | None = None
        self._max_mss_body_atr_override: float | None = None
        self._l1_sl_min_dist: float | None = None
        self._l1_sl_max_dist: float | None = None
        self._l1_tp_floor: float | None = None
        self._l1_tp_ceiling: float | None = None
        self._l1_max_sl_atr: float | None = None
        self._l1_max_sl_chase_atr: float | None = None
        self._l1_ob_only: bool | None = None
        self._l1_align_setup: bool | None = None
        self._l1_london_ny_only: bool | None = None
        self._l2_sl_min_dist: float | None = None
        self._l2_sl_max_dist: float | None = None
        self._l2_tp_floor: float | None = None
        self._l2_tp_ceiling: float | None = None
        self._l2_max_sl_atr: float | None = None
        self._l2_max_sl_chase_atr: float | None = None
        self._l2_exclude_htf_swing_override: bool | None = None
        self._l2_exclude_htf_swing: bool = bool(getattr(_sym_prof_init, "l2_exclude_htf_swing", False))
        self._strategy_mode: AutoStrategyMode = "smc"
        self._displacement_mult: float = 0.5
        self._primary_rr: float = float(getattr(_sym_prof_init, "default_primary_rr", PRIMARY_RR) or PRIMARY_RR)
        self._max_chase_atr: float = float(getattr(_sym_prof_init, "l1_default_max_chase_atr", None) or L1_MAX_CHASE_ATR)
        self._max_mss_body_atr: float = float(L1_MAX_MSS_BODY_ATR)
        self._local_bias: Bias | None = None
        self._advisory_h4_bias: Bias | None = None
        self._advisory_h1_bias: Bias | None = None
        self._quality_results: dict[str, object] = {}
        self._latest_gate: dict[str, object] | None = None
        self._diagnostics: list[dict[str, object]] = []
        self._last_gate_signature: tuple[str, str] | None = None
        self._funnel_counts: dict[str, int] = {
            "closed_bar_decisions": 0,
            "fills": 0,
            "local_bias": 0,
            "zone": 0,
            "retest": 0,
            "mss_displacement": 0,
            "sfp_sweep": 0,
            "outlier": 0,
            "spread_floor": 0,
            "risk_budget": 0,
            "daily_loss": 0,
            "quote_freshness": 0,
            "recovery": 0,
            "data_quality": 0,
        }
        self._latest_sfp_status: str = "Đang rình quét..."
        self._timeframe_preset: str = "3m_9m_1h"
        self._trigger_timeframe: str = "3min"
        self._setup_timeframe: str = "9min"
        self._macro_timeframe: str = "1h"
        self._tick_buffer: list[dict[str, Any]] = []
        self._bypass_daily_loss: bool = False
        self._buffer_atr_mult: float = 0.8
        self._swing_left: int = 2
        self._max_penetration_atr: float = 1.0
        self._min_wick_body_ratio: float = 1.2
        self._eqh_tolerance_atr: float = 0.12
        self._l2_enabled: bool = bool(getattr(_sym_prof_init, "enable_luong_2", True))
        self._l2_timeframe_preset: str = "3m_9m_1h"
        self._l2_trigger_timeframe: str = "3min"
        self._l2_setup_timeframe: str = "9min"
        self._l2_macro_timeframe: str = "1h"
        self._l2_buffer_atr_mult: float = 0.8
        self._l2_swing_left: int = 2
        self._l2_min_penetration_atr: float = MIN_SWEEP_PENETRATION_ATR
        self._l2_primary_rr: float = float(getattr(_sym_prof_init, "l2_default_primary_rr", None) or PRIMARY_RR)
        self._l2_min_opposing_rr: float = float(getattr(_sym_prof_init, "l2_default_min_opposing_rr", None) or MIN_OPPOSING_RR)
        self._l2_max_opposing_rr: float = float(getattr(_sym_prof_init, "l2_default_max_opposing_rr", None) or MAX_OPPOSING_RR)
        self._l2_min_pool_score: float | None = None
        self._l2_allow_counter_setup: bool | None = None
        self._l2_bias: Bias | None = None
        self._l2_local_bias: Bias | None = None
        self._l2_macro_bias: Bias | None = None
        self._l2_last_trigger_at: pd.Timestamp | None = None

    @property
    def _trigger_tf(self) -> str:
        return self._trigger_timeframe

    @property
    def _setup_tf(self) -> str:
        return self._setup_timeframe

    @property
    def _macro_tf(self) -> str:
        return self._macro_timeframe

    @property
    def _l2_trigger_tf(self) -> str:
        return self._l2_trigger_timeframe

    @property
    def _l2_setup_tf(self) -> str:
        return self._l2_setup_timeframe

    @property
    def _l2_macro_tf(self) -> str:
        return self._l2_macro_timeframe

    def _sync_effective_overrides(self) -> None:
        prof = get_symbol_profile(self.symbol)
        self._primary_rr = (
            float(self._primary_rr_override)
            if self._primary_rr_override is not None
            else float(getattr(prof, "default_primary_rr", PRIMARY_RR) or PRIMARY_RR)
        )
        self._max_chase_atr = (
            float(self._max_chase_atr_override)
            if self._max_chase_atr_override is not None
            else float(getattr(prof, "l1_default_max_chase_atr", None) or L1_MAX_CHASE_ATR)
        )
        self._max_mss_body_atr = (
            float(self._max_mss_body_atr_override)
            if self._max_mss_body_atr_override is not None
            else float(L1_MAX_MSS_BODY_ATR)
        )
        self._l2_exclude_htf_swing = (
            bool(self._l2_exclude_htf_swing_override)
            if self._l2_exclude_htf_swing_override is not None
            else bool(getattr(prof, "l2_exclude_htf_swing", False))
        )

    def _uses_independent_l2_timeframes(self) -> bool:
        return (
            self._l2_trigger_timeframe != self._trigger_timeframe
            or self._l2_setup_timeframe != self._setup_timeframe
            or self._l2_macro_timeframe != self._macro_timeframe
        )

    def initialize(self) -> None:
        auto_state = self.store.get_auto_state(self.symbol)
        self._enabled = bool(auto_state.enabled) and self._is_l1_profile_enabled()
        self._baseline_date = auto_state.baseline_date
        self._baseline_equity = auto_state.baseline_equity
        self._strategy_mode = auto_state.strategy_mode
        self._bypass_daily_loss = getattr(auto_state, "bypass_daily_loss", False) or False
        self._timeframe_preset = getattr(auto_state, "timeframe_preset", "3m_9m_1h") or "3m_9m_1h"
        if self._timeframe_preset not in TIMEFRAME_PRESETS:
            self._timeframe_preset = "custom"
        self._trigger_timeframe = getattr(auto_state, "trigger_tf", "3min") or "3min"
        self._setup_timeframe = getattr(auto_state, "setup_tf", "9min") or "9min"
        self._macro_timeframe = getattr(auto_state, "macro_tf", "1h") or "1h"
        if self._trigger_timeframe not in TIMEFRAMES:
            self._trigger_timeframe = "3min"
        if self._setup_timeframe not in TIMEFRAMES:
            self._setup_timeframe = "9min"
        if self._macro_timeframe not in TIMEFRAMES:
            self._macro_timeframe = "1h"
        self._displacement_mult = float(getattr(auto_state, "displacement_mult", 0.5) or 0.5)
        self._buffer_atr_mult = float(getattr(auto_state, "buffer_atr_mult", 0.8) or 0.8)
        self._swing_left = int(getattr(auto_state, "swing_left", 2) or 2)
        self._max_penetration_atr = float(getattr(auto_state, "max_penetration_atr", 1.0) or 1.0)
        self._min_wick_body_ratio = float(getattr(auto_state, "min_wick_body_ratio", 1.2) or 1.2)
        self._eqh_tolerance_atr = float(getattr(auto_state, "eqh_tolerance_atr", 0.12) or 0.12)
        self._l2_enabled = bool(getattr(auto_state, "l2_enabled", True)) and self._is_l2_profile_enabled()
        self._l2_timeframe_preset = getattr(auto_state, "l2_timeframe_preset", None) or self._timeframe_preset
        if self._l2_timeframe_preset not in TIMEFRAME_PRESETS:
            self._l2_timeframe_preset = "custom"
        self._l2_trigger_timeframe = getattr(auto_state, "l2_trigger_tf", None) or self._trigger_timeframe
        self._l2_setup_timeframe = getattr(auto_state, "l2_setup_tf", None) or self._setup_timeframe
        self._l2_macro_timeframe = getattr(auto_state, "l2_macro_tf", None) or self._macro_timeframe
        if self._l2_trigger_timeframe not in TIMEFRAMES:
            self._l2_trigger_timeframe = self._trigger_timeframe
        if self._l2_setup_timeframe not in TIMEFRAMES:
            self._l2_setup_timeframe = self._setup_timeframe
        if self._l2_macro_timeframe not in TIMEFRAMES:
            self._l2_macro_timeframe = self._macro_timeframe
        self._l2_buffer_atr_mult = float(getattr(auto_state, "l2_buffer_atr_mult", self._buffer_atr_mult) or self._buffer_atr_mult)
        self._l2_swing_left = int(getattr(auto_state, "l2_swing_left", self._swing_left) or self._swing_left)
        l2_min_penetration = getattr(auto_state, "l2_min_penetration_atr", None)
        self._l2_min_penetration_atr = float(
            MIN_SWEEP_PENETRATION_ATR if l2_min_penetration is None else l2_min_penetration
        )
        _prof_cur = get_symbol_profile(self.symbol)
        _def_l2_rr = float(getattr(_prof_cur, "l2_default_primary_rr", None) or PRIMARY_RR)
        _def_l2_min_opp = float(getattr(_prof_cur, "l2_default_min_opposing_rr", None) or MIN_OPPOSING_RR)
        _def_l2_max_opp = float(getattr(_prof_cur, "l2_default_max_opposing_rr", None) or MAX_OPPOSING_RR)
        self._l2_primary_rr = float(getattr(auto_state, "l2_primary_rr", _def_l2_rr) or _def_l2_rr)
        self._l2_min_opposing_rr = float(getattr(auto_state, "l2_min_opposing_rr", _def_l2_min_opp) or _def_l2_min_opp)
        self._l2_max_opposing_rr = float(getattr(auto_state, "l2_max_opposing_rr", _def_l2_max_opp) or _def_l2_max_opp)
        l2_pool_raw = getattr(auto_state, "l2_min_pool_score", None)
        _prof_l2_pool = getattr(_prof_cur, "l2_default_min_pool_score", None)
        self._l2_min_pool_score = (
            float(l2_pool_raw)
            if l2_pool_raw is not None
            else (float(_prof_l2_pool) if _prof_l2_pool is not None else None)
        )
        self._primary_rr_override = (
            round(float(auto_state.primary_rr), 2)
            if getattr(auto_state, "primary_rr", None) is not None
            else None
        )
        self._max_chase_atr_override = (
            round(float(auto_state.max_chase_atr), 2)
            if getattr(auto_state, "max_chase_atr", None) is not None
            else None
        )
        self._max_mss_body_atr_override = (
            round(float(auto_state.max_mss_body_atr), 2)
            if getattr(auto_state, "max_mss_body_atr", None) is not None
            else None
        )
        self._l1_sl_min_dist = (
            round(float(auto_state.l1_sl_min_dist), 5)
            if getattr(auto_state, "l1_sl_min_dist", None) is not None
            else None
        )
        self._l1_sl_max_dist = (
            round(float(auto_state.l1_sl_max_dist), 5)
            if getattr(auto_state, "l1_sl_max_dist", None) is not None
            else None
        )
        self._l1_tp_floor = (
            round(float(auto_state.l1_tp_floor), 5)
            if getattr(auto_state, "l1_tp_floor", None) is not None
            else None
        )
        self._l1_tp_ceiling = (
            round(float(auto_state.l1_tp_ceiling), 5)
            if getattr(auto_state, "l1_tp_ceiling", None) is not None
            else None
        )
        self._l1_max_sl_atr = (
            round(float(auto_state.l1_max_sl_atr), 2)
            if getattr(auto_state, "l1_max_sl_atr", None) is not None
            else None
        )
        self._l1_max_sl_chase_atr = (
            round(float(auto_state.l1_max_sl_chase_atr), 2)
            if getattr(auto_state, "l1_max_sl_chase_atr", None) is not None
            else None
        )
        l1_ob_raw = getattr(auto_state, "l1_ob_only", None)
        self._l1_ob_only = None if l1_ob_raw is None else bool(l1_ob_raw)
        l1_al_raw = getattr(auto_state, "l1_align_setup", None)
        self._l1_align_setup = None if l1_al_raw is None else bool(l1_al_raw)
        l1_ln_raw = getattr(auto_state, "l1_london_ny_only", None)
        self._l1_london_ny_only = None if l1_ln_raw is None else bool(l1_ln_raw)
        self._l2_sl_min_dist = (
            round(float(auto_state.l2_sl_min_dist), 5)
            if getattr(auto_state, "l2_sl_min_dist", None) is not None
            else None
        )
        self._l2_sl_max_dist = (
            round(float(auto_state.l2_sl_max_dist), 5)
            if getattr(auto_state, "l2_sl_max_dist", None) is not None
            else None
        )
        self._l2_tp_floor = (
            round(float(auto_state.l2_tp_floor), 5)
            if getattr(auto_state, "l2_tp_floor", None) is not None
            else None
        )
        self._l2_tp_ceiling = (
            round(float(auto_state.l2_tp_ceiling), 5)
            if getattr(auto_state, "l2_tp_ceiling", None) is not None
            else None
        )
        self._l2_max_sl_atr = (
            round(float(auto_state.l2_max_sl_atr), 2)
            if getattr(auto_state, "l2_max_sl_atr", None) is not None
            else None
        )
        self._l2_max_sl_chase_atr = (
            round(float(auto_state.l2_max_sl_chase_atr), 2)
            if getattr(auto_state, "l2_max_sl_chase_atr", None) is not None
            else None
        )
        l2_eh_raw = getattr(auto_state, "l2_exclude_htf_swing", None)
        self._l2_exclude_htf_swing_override = None if l2_eh_raw is None else bool(l2_eh_raw)
        self._sync_effective_overrides()
        l1_live_raw = getattr(auto_state, "l1_live_mode", None)
        self._l1_live_mode = self._is_l1_profile_enabled() and (
            bool(l1_live_raw)
            if l1_live_raw is not None
            else bool(getattr(_prof_cur, "l1_live_mode", False))
        )
        l2_live_raw = getattr(auto_state, "l2_live_mode", None)
        self._l2_live_mode = self._is_l2_profile_enabled() and (
            bool(l2_live_raw)
            if l2_live_raw is not None
            else bool(getattr(_prof_cur, "l2_live_mode", False))
        )
        l2_counter_raw = getattr(auto_state, "l2_allow_counter_setup", None)
        self._l2_allow_counter_setup = None if l2_counter_raw is None else bool(l2_counter_raw)
        self._restore_setup(auto_state.setup_json)

        now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
        try:
            self._load_symbol_history(self.symbol)
            self._warm_up_closed_frames(now_msc)
            self._verify_warmup_history()
            self._set_history_status(
                self.symbol,
                "ready",
                progress="Local closed-bar history is ready.",
            )
        except Exception as exc:
            self._history_ready = False
            self._history_error = f"Tick history unavailable: {exc}"
            self._set_history_status(
                self.symbol,
                "checking",
                progress="Checking saved tick history.",
                error=self._history_error,
            )

        self._initialized = True
        if self._enabled:
            try:
                self._ensure_baseline(now_msc)
                reason = self._recovery_block_reason()
                if reason:
                    self._entry_block_reason = reason
                if reason:
                    self._enabled = True
            except Exception as exc:
                self._entry_block_reason = f"Daily baseline unavailable: {exc}"

    def _flow_delegated_to_unified(self, slot: int) -> bool:
        if self._experimental_flows is None:
            return False
        runners = getattr(self._experimental_flows, "runners", None)
        if not isinstance(runners, dict):
            return False
        fid = core_slot_flow_id(self.symbol, slot).upper()
        return fid in runners

    def process_tick(self, quote: Quote) -> None:
        if not self._initialized:
            self.initialize()
        if quote.symbol.casefold() != self.symbol.casefold():
            return

        self._last_quote = quote
        self._entry_block_reason = None
        now_mono = _time.monotonic()
        if not (
            getattr(self, "_ready_stale_logged", False)
            and now_mono <= getattr(self, "_ready_deadline_mono", 0.0)
        ):
            self._ready_to_open = None
            self._pending_l1_setup = None
            self._ready_stale_logged = False
        if not (
            getattr(self, "_l1_ready_stale_logged", False)
            and now_mono <= getattr(self, "_l1_ready_deadline_mono", 0.0)
        ):
            self._l1_ready_to_open = None
            self._l1_pending_setup = None
            self._l1_ready_stale_logged = False
        self._l1_entry_block_reason = None
        if not (
            getattr(self, "_l2_ready_stale_logged", False)
            and now_mono <= getattr(self, "_l2_ready_deadline_mono", 0.0)
        ):
            self._l2_ready_to_open = None
            self._l2_ready_stale_logged = False
        if not (
            getattr(self, "_l2_live_ready_stale_logged", False)
            and now_mono <= getattr(self, "_l2_live_ready_deadline_mono", 0.0)
        ):
            self._l2_live_ready_to_open = None
            self._l2_live_ready_stale_logged = False
        self._l2_entry_block_reason = None

        now_msc = quote.time_msc
        last_sync = getattr(self, "_last_db_sync_msc", 0)
        if now_msc - last_sync >= 5000:
            self._last_db_sync_msc = now_msc
            self.sync_from_db_if_changed()

        self._append_tick(quote)
        should_refresh = self._should_refresh_frames(quote.time_msc)
        if should_refresh:
            crossed_tfs = self._crossed_timeframes(quote.time_msc)
            self._flush_tick_buffer()
            self._refresh_frames(crossed_tfs=crossed_tfs)
            self._last_resample_time_msc = quote.time_msc
            self._process_closed_frames(quote)
        elif self._bias is None and (
            getattr(self, "_last_bias_probe_msc", None) is None
            or abs(quote.time_msc - int(getattr(self, "_last_bias_probe_msc", 0))) >= 5000
        ):
            self._last_bias_probe_msc = quote.time_msc
            self._process_closed_frames(quote)
        elif self._experimental_flows is not None and hasattr(self._experimental_flows, "retry_pending_quote"):
            try:
                self._experimental_flows.retry_pending_quote(quote)
            except Exception as exc:
                logger.debug("[%s] experimental_flows retry_pending_quote error: %s", self.symbol, exc)

        l1_delegated = self._flow_delegated_to_unified(1)
        l2_delegated = self._flow_delegated_to_unified(2)
        l1_prof_on = self._is_l1_profile_enabled() and not l1_delegated
        l2_prof_on = self._is_l2_enabled() and not l2_delegated
        if l1_prof_on and self._uses_isolated_l1_paper() and self._enabled and not self._paused:
            self._try_l1_paper_entry(quote)
        if not l2_delegated and self._uses_isolated_l2_paper() and self._is_l2_enabled():
            self._try_l2_paper_entry(quote)

        l1_live_active = bool(l1_prof_on and self._enabled and not self._paused and not self._uses_isolated_l1_paper())
        l2_live_active = bool(l2_prof_on and not self._uses_isolated_l2_paper())
        if l1_live_active or l2_live_active:
            live_ok, _ = self._live_status_pair()
            if live_ok or not self._executor_is_live():
                try:
                    self._ensure_baseline(quote.time_msc)
                except Exception as exc:
                    self._entry_block_reason = f"Daily baseline unavailable: {exc}"
                    self._record_gate(
                        "recovery", self._entry_block_reason,
                        pd.to_datetime(quote.time_msc, unit="ms", utc=True), {},
                    )
                    return
            self._try_entry(quote)

    def on_symbol_changed(self, symbol: str) -> None:
        sym_clean = symbol.strip()
        if sym_clean.casefold() == self.symbol.strip().casefold():
            return
        self._setup = None
        self._setup_stack.clear()
        self._pending_l1_setup = None
        self._l1_ready_to_open = None
        self._l1_ready_ctx = None
        self._l1_pending_setup = None
        self._l1_entry_block_reason = None
        self._l2_ready_to_open = None
        self._l2_ready_ctx = None
        self._l2_entry_block_reason = None
        self._l2_live_ready_to_open = None
        self._l2_live_ready_ctx = None
        self._l2_bias = None
        self._l2_local_bias = None
        self._l2_macro_bias = None
        self._l2_last_trigger_at = None
        self._tick_buffer.clear()
        self._rates_synced = False
        self._bias = None
        self._local_bias = None
        self._advisory_h4_bias = None
        self._advisory_h1_bias = None
        self._quality_results.clear()
        self._latest_gate = None
        self._last_gate_signature = None
        self.symbol = symbol.strip()
        self._last_quote = None
        self._ready_to_open = None
        self._ticks = pd.DataFrame()
        self._last_resample_time_msc = None
        self._frames.clear()
        self._last_closed_at.clear()
        self._cold_tf_heal_attempt_mono.clear()
        self._prev_active_timeframes.clear()
        self._history_ready = False
        self._history_error = None
        self._entry_block_reason = None
        try:
            self._load_symbol_history(self.symbol)
            self._warm_up_closed_frames(
                int(datetime.now(timezone.utc).timestamp() * 1000)
            )
            self._verify_warmup_history()
            self._set_history_status(
                symbol,
                "ready",
                progress="Local closed-bar history is ready.",
            )
        except Exception as exc:
            self._history_ready = False
            self._history_error = f"Tick history unavailable: {exc}"
            self._set_history_status(
                symbol,
                "checking",
                progress="Checking saved tick history.",
                error=self._history_error,
            )
        self._persist_state()

    def set_enabled(self, enabled: bool) -> AutoTradingStatus:
        if enabled:
            self._paused = False
            self._enabled = True
            if self._uses_isolated_l1_paper():
                self._entry_block_reason = None
            elif self._executor_is_live() and not self._live_status_pair()[0]:
                self._entry_block_reason = self._live_status_pair()[1]
            else:
                try:
                    reference = (
                        self._last_quote.time_msc
                        if self._last_quote is not None
                        else int(datetime.now(timezone.utc).timestamp() * 1000)
                    )
                    self._ensure_baseline(reference)
                    self._entry_block_reason = self._recovery_block_reason()
                except Exception as exc:
                    self._enabled = False
                    self._entry_block_reason = f"Daily baseline unavailable: {exc}"
        else:
            self._enabled = False
            self._paused = False
            self._setup = None
            self._setup_stack.clear()
            self._ready_to_open = None
            self._l1_ready_to_open = None
            self._entry_block_reason = None
        self._persist_state()
        return self.status()

    def set_strategy_mode(self, mode: AutoStrategyMode) -> AutoTradingStatus:
        if mode != "smc":
            raise ValueError(f"Unsupported auto strategy mode: {mode!r}.")
        if mode == self._strategy_mode:
            return self.status()
        self._strategy_mode = "smc"
        self._setup = None
        self._ready_to_open = None
        self._entry_block_reason = None
        self._persist_state()
        return self.status()

    def set_displacement_mult(self, mult: float) -> AutoTradingStatus:
        if mult <= 0 or not math.isfinite(mult):
            raise ValueError("Displacement ATR multiplier phải là số dương lớn hơn 0.")
        self._displacement_mult = round(float(mult), 2)
        self._persist_state()
        return self.status()

    def set_buffer_atr_mult(self, mult: float) -> AutoTradingStatus:
        if mult <= 0 or not math.isfinite(mult):
            raise ValueError("Buffer ATR multiplier phải là số dương lớn hơn 0.")
        self._buffer_atr_mult = round(float(mult), 2)
        self._persist_state()
        return self.status()

    def set_swing_left(self, left: int) -> AutoTradingStatus:
        if left < 1:
            raise ValueError("Swing Left phải là số nguyên >= 1.")
        self._swing_left = int(left)
        self._persist_state()
        return self.status()

    def set_custom_timeframes(
        self,
        trigger_tf: str,
        setup_tf: str,
        macro_tf: str,
        preset: str | None = None,
        displacement_mult: float | None = None,
        buffer_atr_mult: float | None = None,
        swing_left: int | None = None,
        max_penetration_atr: float | None = None,
        min_wick_body_ratio: float | None = None,
        eqh_tolerance_atr: float | None = None,
        primary_rr: float | None = None,
        clear_primary_rr: bool = False,
        max_chase_atr: float | None = None,
        clear_max_chase_atr: bool = False,
        max_mss_body_atr: float | None = None,
        clear_max_mss_body_atr: bool = False,
        l1_sl_min_dist: float | None = None,
        clear_l1_sl_min_dist: bool = False,
        l1_sl_max_dist: float | None = None,
        clear_l1_sl_max_dist: bool = False,
        l1_tp_floor: float | None = None,
        clear_l1_tp_floor: bool = False,
        l1_tp_ceiling: float | None = None,
        clear_l1_tp_ceiling: bool = False,
        l1_max_sl_atr: float | None = None,
        clear_l1_max_sl_atr: bool = False,
        l1_max_sl_chase_atr: float | None = None,
        clear_l1_max_sl_chase_atr: bool = False,
        l1_ob_only: bool | None = None,
        clear_l1_ob_only: bool = False,
        l1_align_setup: bool | None = None,
        clear_l1_align_setup: bool = False,
        l1_london_ny_only: bool | None = None,
        clear_l1_london_ny_only: bool = False,
    ) -> AutoTradingStatus:
        if trigger_tf not in TIMEFRAMES:
            raise ValueError(f"Unsupported trigger timeframe: {trigger_tf!r}. Supported: {', '.join(TIMEFRAMES.keys())}.")
        if setup_tf not in TIMEFRAMES:
            raise ValueError(f"Unsupported setup timeframe: {setup_tf!r}. Supported: {', '.join(TIMEFRAMES.keys())}.")
        if macro_tf not in TIMEFRAMES:
            raise ValueError(f"Unsupported macro timeframe: {macro_tf!r}. Supported: {', '.join(TIMEFRAMES.keys())}.")
        if TIMEFRAMES[trigger_tf] >= TIMEFRAMES[setup_tf]:
            raise ValueError(f"Trigger timeframe ({trigger_tf}) phải nhỏ hơn Setup timeframe ({setup_tf}).")
        if TIMEFRAMES[setup_tf] > TIMEFRAMES[macro_tf]:
            raise ValueError(f"Setup timeframe ({setup_tf}) phải nhỏ hơn hoặc bằng Macro timeframe ({macro_tf}).")

        changed = (
            trigger_tf != self._trigger_timeframe
            or setup_tf != self._setup_timeframe
            or macro_tf != self._macro_timeframe
        )
        if changed and self._has_open_l1_position():
            raise ValueError(
                f"Không thể đổi khung thời gian khi đang có vị thế Auto mở ({self.symbol})."
            )

        def _val_pos(val: float | None, name: str, digits: int = 2) -> float | None:
            if val is None:
                return None
            if val <= 0 or not math.isfinite(val):
                raise ValueError(f"{name} phải là số dương > 0.")
            return round(float(val), digits)

        def _next_opt_pos(
            cur_val: float | None,
            new_val: float | None,
            clear_flag: bool,
            name: str,
            digits: int = 5,
        ) -> float | None:
            if clear_flag:
                return None
            if new_val is not None:
                return _val_pos(new_val, name, digits=digits)
            return cur_val

        def _next_opt_bool(
            cur_val: bool | None,
            new_val: bool | None,
            clear_flag: bool,
        ) -> bool | None:
            if clear_flag:
                return None
            if new_val is not None:
                return bool(new_val)
            return cur_val

        new_rr_ov = _next_opt_pos(self._primary_rr_override, primary_rr, clear_primary_rr, "Primary RR", digits=2)
        new_chase_ov = _next_opt_pos(self._max_chase_atr_override, max_chase_atr, clear_max_chase_atr, "Max Chase ATR", digits=2)
        new_mss_body_ov = _next_opt_pos(self._max_mss_body_atr_override, max_mss_body_atr, clear_max_mss_body_atr, "Max MSS Body ATR", digits=2)
        new_disp = _val_pos(displacement_mult, "Displacement ATR multiplier")
        new_buf = _val_pos(buffer_atr_mult, "Buffer ATR multiplier")
        new_pen = _val_pos(max_penetration_atr, "Max Penetration ATR multiplier")
        new_wick = _val_pos(min_wick_body_ratio, "Min Wick/Body Ratio")
        new_eqh = _val_pos(eqh_tolerance_atr, "EQH Tolerance ATR", digits=3)
        new_swing: int | None = None
        if swing_left is not None:
            if int(swing_left) < 1:
                raise ValueError("Swing Left phải là số nguyên >= 1.")
            new_swing = int(swing_left)

        next_l1_sl_min = _next_opt_pos(self._l1_sl_min_dist, l1_sl_min_dist, clear_l1_sl_min_dist, "L1 SL Min Dist")
        next_l1_sl_max = _next_opt_pos(self._l1_sl_max_dist, l1_sl_max_dist, clear_l1_sl_max_dist, "L1 SL Max Dist")
        next_l1_tp_floor = _next_opt_pos(self._l1_tp_floor, l1_tp_floor, clear_l1_tp_floor, "L1 TP Floor")
        next_l1_tp_ceiling = _next_opt_pos(self._l1_tp_ceiling, l1_tp_ceiling, clear_l1_tp_ceiling, "L1 TP Ceiling")
        next_l1_max_sl_atr = _next_opt_pos(self._l1_max_sl_atr, l1_max_sl_atr, clear_l1_max_sl_atr, "L1 Max SL ATR", digits=2)
        next_l1_max_sl_chase = _next_opt_pos(self._l1_max_sl_chase_atr, l1_max_sl_chase_atr, clear_l1_max_sl_chase_atr, "L1 Max SL Chase ATR", digits=2)
        next_l1_ob = _next_opt_bool(self._l1_ob_only, l1_ob_only, clear_l1_ob_only)
        next_l1_align = _next_opt_bool(self._l1_align_setup, l1_align_setup, clear_l1_align_setup)
        next_l1_lon_ny = _next_opt_bool(self._l1_london_ny_only, l1_london_ny_only, clear_l1_london_ny_only)

        prof = get_symbol_profile(self.symbol)
        rprof = get_risk_profile(self.symbol)
        eff_sl_min = next_l1_sl_min if next_l1_sl_min is not None else (getattr(prof, "l1_sl_min_dist", None) if prof else None)
        eff_sl_max = next_l1_sl_max if next_l1_sl_max is not None else (getattr(prof, "l1_sl_max_dist", None) if prof else None)
        if eff_sl_min is None:
            eff_sl_min = float(rprof.abs_min_dist)
        if eff_sl_max is None:
            eff_sl_max = float(rprof.max_dist)
        if eff_sl_min > eff_sl_max:
            raise ValueError(f"L1 SL Min Dist ({eff_sl_min}) không được lớn hơn L1 SL Max Dist ({eff_sl_max}).")

        eff_tp_floor = next_l1_tp_floor if next_l1_tp_floor is not None else (getattr(prof, "l1_tp_floor", None) if prof else None)
        eff_tp_ceil = next_l1_tp_ceiling if next_l1_tp_ceiling is not None else (getattr(prof, "l1_tp_ceiling", None) if prof else None)
        if eff_tp_floor is None:
            eff_tp_floor = float(rprof.tp_floor)
        if eff_tp_ceil is None:
            eff_tp_ceil = float(rprof.tp_ceiling)
        if eff_tp_floor > eff_tp_ceil:
            raise ValueError(f"L1 TP Floor ({eff_tp_floor}) không được lớn hơn L1 TP Ceiling ({eff_tp_ceil}).")

        eff_sl_atr = next_l1_max_sl_atr if next_l1_max_sl_atr is not None else (getattr(prof, "l1_max_sl_atr", None) if prof else None)
        eff_chase_atr = next_l1_max_sl_chase if next_l1_max_sl_chase is not None else (getattr(prof, "l1_max_sl_chase_atr", None) if prof else None)
        if eff_sl_atr is None:
            eff_sl_atr = float(MAX_SL_ATR_L1)
        if eff_chase_atr is None:
            eff_chase_atr = float(MAX_SL_CHASE_ATR_L1)
        if eff_sl_atr > eff_chase_atr:
            raise ValueError(f"L1 Max SL ATR ({eff_sl_atr}) không được lớn hơn L1 Max SL Chase ATR ({eff_chase_atr}).")

        extra_changed = False
        if new_rr_ov != self._primary_rr_override:
            self._primary_rr_override = new_rr_ov
            extra_changed = True
        if new_chase_ov != self._max_chase_atr_override:
            self._max_chase_atr_override = new_chase_ov
            extra_changed = True
        if new_mss_body_ov != self._max_mss_body_atr_override:
            self._max_mss_body_atr_override = new_mss_body_ov
            extra_changed = True
        for attr, nxt in (
            ("_l1_sl_min_dist", next_l1_sl_min),
            ("_l1_sl_max_dist", next_l1_sl_max),
            ("_l1_tp_floor", next_l1_tp_floor),
            ("_l1_tp_ceiling", next_l1_tp_ceiling),
            ("_l1_max_sl_atr", next_l1_max_sl_atr),
            ("_l1_max_sl_chase_atr", next_l1_max_sl_chase),
            ("_l1_ob_only", next_l1_ob),
            ("_l1_align_setup", next_l1_align),
            ("_l1_london_ny_only", next_l1_lon_ny),
        ):
            if getattr(self, attr) != nxt:
                setattr(self, attr, nxt)
                extra_changed = True
        self._sync_effective_overrides()
        if new_disp is not None and new_disp != self._displacement_mult:
            self._displacement_mult = new_disp
            extra_changed = True
        if new_buf is not None and new_buf != self._buffer_atr_mult:
            self._buffer_atr_mult = new_buf
            extra_changed = True
        if new_swing is not None and new_swing != self._swing_left:
            self._swing_left = new_swing
            extra_changed = True
        if new_pen is not None and new_pen != self._max_penetration_atr:
            self._max_penetration_atr = new_pen
            extra_changed = True
        if new_wick is not None and new_wick != self._min_wick_body_ratio:
            self._min_wick_body_ratio = new_wick
            extra_changed = True
        if new_eqh is not None and new_eqh != self._eqh_tolerance_atr:
            self._eqh_tolerance_atr = new_eqh
            extra_changed = True

        matched_preset = "custom"
        for p_name, p_cfg in TIMEFRAME_PRESETS.items():
            if p_name != "custom" and p_cfg["trigger"] == trigger_tf and p_cfg["setup"] == setup_tf and p_cfg["macro"] == macro_tf:
                matched_preset = p_name
                break
        if preset and preset in TIMEFRAME_PRESETS and preset != "custom":
            matched_preset = preset

        all_frames_ready = all(
            tf in self._frames and not self._frames[tf].empty
            for tf in (trigger_tf, setup_tf, macro_tf, "1h", "4h")
        )
        if (
            not changed
            and not extra_changed
            and matched_preset == self._timeframe_preset
            and all_frames_ready
            and self._bias is not None
        ):
            return self.status()

        if not changed and extra_changed and all_frames_ready:
            self._persist_state()
            return self.status()

        self._timeframe_preset = matched_preset
        self._trigger_timeframe = trigger_tf
        self._setup_timeframe = setup_tf
        self._macro_timeframe = macro_tf
        self._setup = None
        self._setup_stack.clear()
        self._ready_to_open = None
        self._entry_block_reason = None
        self._last_closed_at.clear()
        self._persist_state()

        symbol = self.symbol
        logger.info(
            "Đang đổi bộ Timeframe cho %s: Trigger=%s, Setup=%s, Macro=%s (Disp=%.2fx)",
            symbol, trigger_tf, setup_tf, macro_tf, self._displacement_mult,
        )

        self._sync_rates_from_mt5_or_store(symbol)

        needed = {self._trigger_timeframe, self._setup_timeframe, self._macro_timeframe, "1h", "4h"}
        if not self._ticks.empty:
            recent_ticks = self._ticks.tail(20_000) if len(self._ticks) > 20_000 else self._ticks
            for tf in needed:
                if tf not in self._frames or self._frames[tf].empty:
                    logger.info("Resample nến %s từ ticks cho %s...", tf, symbol)
                    self._frames[tf] = resample_ticks(recent_ticks, tf).tail(300).reset_index(drop=True)

        for tf in needed:
            cnt = len(self._frames.get(tf, []))
            logger.info("Khung nến %s: sẵn sàng %s nến", tf, cnt)

        now_msc = (
            self._last_quote.time_msc
            if self._last_quote is not None
            else int(datetime.now(timezone.utc).timestamp() * 1000)
        )
        self._warm_up_closed_frames(now_msc)
        logger.info(
            "Cập nhật thành công bộ Timeframe mới! Bias=%s, Local Bias=%s, Stage=%s",
            self._bias, self._local_bias, self._setup.stage if self._setup else "idle",
        )
        return self.status()

    def set_timeframe_preset(self, preset: str) -> AutoTradingStatus:
        if preset not in TIMEFRAME_PRESETS:
            raise ValueError(
                f"Unsupported timeframe preset: {preset!r}. Supported: {', '.join(TIMEFRAME_PRESETS.keys())}."
            )
        cfg = TIMEFRAME_PRESETS[preset]
        return self.set_custom_timeframes(
            trigger_tf=cfg["trigger"],
            setup_tf=cfg["setup"],
            macro_tf=cfg["macro"],
            preset=preset,
        )

    def _has_open_flow_position_in_mode(self, *, is_l2: bool, live_mode: bool) -> bool:
        sym_cf = self.symbol.strip().casefold()
        if not live_mode:
            iso_store = self._l2_store if is_l2 else self._l1_store
            if iso_store is None:
                return False
            return any(p.symbol.strip().casefold() == sym_cf for p in iso_store.get_open_positions())
        origins = self._matching_origins_for_flow(is_l2=is_l2)
        for p in self.store.get_open_positions():
            if p.symbol.strip().casefold() != sym_cf:
                continue
            try:
                orig = str(self.store.get_position_origin(p.position_id) or "")
            except Exception:
                orig = ""
            if orig in origins:
                return True
        return False

    def _has_open_l1_position(self) -> bool:
        return self._has_open_flow_position_in_mode(is_l2=False, live_mode=False) or self._has_open_flow_position_in_mode(
            is_l2=False, live_mode=True
        )

    def _has_open_l2_position(self) -> bool:
        return self._has_open_flow_position_in_mode(is_l2=True, live_mode=False) or self._has_open_flow_position_in_mode(
            is_l2=True, live_mode=True
        )

    def set_l1_config(
        self,
        *,
        enabled: bool | None = None,
        paused: bool | None = None,
        l1_live_mode: bool | None = None,
        execution_mode: str | None = None,
    ) -> AutoTradingStatus:
        if execution_mode is not None:
            em = str(execution_mode).strip().lower()
            if em not in ("paper", "live"):
                raise ValueError("execution_mode phải là 'paper' hoặc 'live'.")
            l1_live_mode = em == "live"
        if l1_live_mode is not None:
            next_live = bool(l1_live_mode)
            if next_live != self._l1_live_mode and self._has_open_flow_position_in_mode(
                is_l2=False, live_mode=self._l1_live_mode
            ):
                cur_lbl = "LIVE MT5" if self._l1_live_mode else "Paper"
                raise ValueError(
                    f"{self.symbol} {self._public_flow_label(False)}: Đang có vị thế {cur_lbl} mở — "
                    "hãy đóng vị thế trước khi đổi chế độ Paper/Live."
                )
            if next_live:
                self._ensure_live_ready_for_switch()

        if l1_live_mode is not None:
            self._l1_live_mode = bool(l1_live_mode)
            self._ready_to_open = None
            self._l1_ready_to_open = None
            self._entry_block_reason = None
            self._l1_entry_block_reason = None
        if enabled is not None:
            if enabled and not self._is_l1_profile_enabled():
                raise ValueError(f"{self.symbol} không mở Luồng 1 trong SymbolProfile.")
            if enabled:
                self._paused = False
                self._enabled = True
                if not self._uses_isolated_l1_paper():
                    try:
                        ref_msc = (
                            self._last_quote.time_msc
                            if self._last_quote is not None
                            else int(datetime.now(timezone.utc).timestamp() * 1000)
                        )
                        self._ensure_baseline(ref_msc)
                        self._entry_block_reason = self._recovery_block_reason()
                    except Exception as exc:
                        self._enabled = False
                        self._entry_block_reason = f"Daily baseline unavailable: {exc}"
                else:
                    self._entry_block_reason = None
            else:
                self._enabled = False
                self._paused = False
                self._setup = None
                self._setup_stack.clear()
                self._ready_to_open = None
                self._l1_ready_to_open = None
                self._entry_block_reason = None
        if paused is not None:
            self._paused = bool(paused)
        self._persist_state()
        return self.status()

    def set_l2_config(
        self,
        *,
        l2_enabled: bool | None = None,
        l2_timeframe_preset: str | None = None,
        l2_trigger_tf: str | None = None,
        l2_setup_tf: str | None = None,
        l2_macro_tf: str | None = None,
        l2_buffer_atr_mult: float | None = None,
        l2_swing_left: int | None = None,
        max_penetration_atr: float | None = None,
        min_wick_body_ratio: float | None = None,
        eqh_tolerance_atr: float | None = None,
        l2_min_penetration_atr: float | None = None,
        l2_primary_rr: float | None = None,
        l2_min_opposing_rr: float | None = None,
        l2_max_opposing_rr: float | None = None,
        l2_min_pool_score: float | None = None,
        clear_l2_min_pool_score: bool = False,
        l2_allow_counter_setup: bool | None = None,
        clear_l2_allow_counter_setup: bool = False,
        l2_sl_min_dist: float | None = None,
        clear_l2_sl_min_dist: bool = False,
        l2_sl_max_dist: float | None = None,
        clear_l2_sl_max_dist: bool = False,
        l2_tp_floor: float | None = None,
        clear_l2_tp_floor: bool = False,
        l2_tp_ceiling: float | None = None,
        clear_l2_tp_ceiling: bool = False,
        l2_max_sl_atr: float | None = None,
        clear_l2_max_sl_atr: bool = False,
        l2_max_sl_chase_atr: float | None = None,
        clear_l2_max_sl_chase_atr: bool = False,
        l2_exclude_htf_swing: bool | None = None,
        clear_l2_exclude_htf_swing: bool = False,
        l2_live_mode: bool | None = None,
        execution_mode: str | None = None,
        _verify_live: bool = True,
    ) -> AutoTradingStatus:
        if not self._is_l2_profile_enabled() and (
            l2_enabled is True or l2_live_mode is True or (execution_mode or "").strip().lower() == "live"
        ):
            raise ValueError(f"{self.symbol}: Luồng L2 đã bị loại bỏ khỏi hồ sơ chiến lược.")
        if execution_mode is not None:
            em = str(execution_mode).strip().lower()
            if em not in ("paper", "live"):
                raise ValueError("execution_mode phải là 'paper' hoặc 'live'.")
            l2_live_mode = em == "live"
        if l2_timeframe_preset is not None and not (l2_trigger_tf and l2_setup_tf and l2_macro_tf):
            if l2_timeframe_preset not in TIMEFRAME_PRESETS:
                raise ValueError(
                    f"Unsupported L2 timeframe preset: {l2_timeframe_preset!r}."
                )
            cfg = TIMEFRAME_PRESETS[l2_timeframe_preset]
            l2_trigger_tf = cfg["trigger"]
            l2_setup_tf = cfg["setup"]
            l2_macro_tf = cfg["macro"]

        next_trig = l2_trigger_tf or self._l2_trigger_timeframe
        next_setup = l2_setup_tf or self._l2_setup_timeframe
        next_macro = l2_macro_tf or self._l2_macro_timeframe
        if next_trig not in TIMEFRAMES:
            raise ValueError(f"Unsupported L2 trigger timeframe: {next_trig!r}.")
        if next_setup not in TIMEFRAMES:
            raise ValueError(f"Unsupported L2 setup timeframe: {next_setup!r}.")
        if next_macro not in TIMEFRAMES:
            raise ValueError(f"Unsupported L2 macro timeframe: {next_macro!r}.")
        if TIMEFRAMES[next_trig] >= TIMEFRAMES[next_setup]:
            raise ValueError(f"L2 Trigger timeframe ({next_trig}) phải nhỏ hơn L2 Setup timeframe ({next_setup}).")
        if TIMEFRAMES[next_setup] > TIMEFRAMES[next_macro]:
            raise ValueError(f"L2 Setup timeframe ({next_setup}) phải nhỏ hơn hoặc bằng L2 Macro timeframe ({next_macro}).")

        tf_changed = (
            next_trig != self._l2_trigger_timeframe
            or next_setup != self._l2_setup_timeframe
            or next_macro != self._l2_macro_timeframe
        )
        if tf_changed and self._has_open_l2_position():
            raise ValueError(
                f"Không thể đổi khung thời gian Luồng 2 khi đang có vị thế mở ({self.symbol})."
            )

        next_buf = self._l2_buffer_atr_mult
        if l2_buffer_atr_mult is not None:
            if l2_buffer_atr_mult <= 0 or not math.isfinite(l2_buffer_atr_mult):
                raise ValueError("L2 Buffer ATR multiplier phải là số dương > 0.")
            next_buf = round(float(l2_buffer_atr_mult), 2)
        next_swing = self._l2_swing_left
        if l2_swing_left is not None:
            if int(l2_swing_left) < 1:
                raise ValueError("L2 Swing Left phải là số nguyên >= 1.")
            next_swing = int(l2_swing_left)
        next_pen = self._max_penetration_atr
        if max_penetration_atr is not None:
            if max_penetration_atr <= 0 or not math.isfinite(max_penetration_atr):
                raise ValueError("L2 Max Penetration ATR phải > 0.")
            next_pen = round(float(max_penetration_atr), 2)
        next_wick = self._min_wick_body_ratio
        if min_wick_body_ratio is not None:
            if min_wick_body_ratio <= 0 or not math.isfinite(min_wick_body_ratio):
                raise ValueError("L2 Min Wick/Body Ratio phải > 0.")
            next_wick = round(float(min_wick_body_ratio), 2)
        next_eqh = self._eqh_tolerance_atr
        if eqh_tolerance_atr is not None:
            if eqh_tolerance_atr <= 0 or not math.isfinite(eqh_tolerance_atr):
                raise ValueError("L2 EQH Tolerance ATR phải > 0.")
            next_eqh = round(float(eqh_tolerance_atr), 3)
        next_min_pen = self._l2_min_penetration_atr
        if l2_min_penetration_atr is not None:
            if l2_min_penetration_atr < 0 or not math.isfinite(l2_min_penetration_atr):
                raise ValueError("L2 Min Penetration ATR phải >= 0.")
            next_min_pen = round(float(l2_min_penetration_atr), 4)
        next_prim_rr = self._l2_primary_rr
        if l2_primary_rr is not None:
            if l2_primary_rr <= 0 or not math.isfinite(l2_primary_rr):
                raise ValueError("L2 Primary RR phải > 0.")
            next_prim_rr = round(float(l2_primary_rr), 2)
        next_min_opp = self._l2_min_opposing_rr
        if l2_min_opposing_rr is not None:
            if l2_min_opposing_rr <= 0 or not math.isfinite(l2_min_opposing_rr):
                raise ValueError("L2 Min Opposing RR phải > 0.")
            next_min_opp = round(float(l2_min_opposing_rr), 2)
        next_max_opp = self._l2_max_opposing_rr
        if l2_max_opposing_rr is not None:
            if l2_max_opposing_rr <= 0 or not math.isfinite(l2_max_opposing_rr):
                raise ValueError("L2 Max Opposing RR phải > 0.")
            next_max_opp = round(float(l2_max_opposing_rr), 2)
        if next_min_opp > next_max_opp:
            raise ValueError("L2 Min Opposing RR không được lớn hơn L2 Max Opposing RR.")

        next_pool_score = self._l2_min_pool_score
        if clear_l2_min_pool_score:
            next_pool_score = None
        elif l2_min_pool_score is not None:
            if l2_min_pool_score <= 0 or not math.isfinite(l2_min_pool_score):
                raise ValueError("L2 Min Pool Score phải > 0.")
            next_pool_score = round(float(l2_min_pool_score), 2)

        def _next_l2_opt(
            cur_v: float | None,
            new_v: float | None,
            clr: bool,
            label: str,
            digits: int = 5,
        ) -> float | None:
            if clr:
                return None
            if new_v is not None:
                if new_v <= 0 or not math.isfinite(new_v):
                    raise ValueError(f"{label} phải > 0.")
                return round(float(new_v), digits)
            return cur_v

        next_l2_sl_min = _next_l2_opt(self._l2_sl_min_dist, l2_sl_min_dist, clear_l2_sl_min_dist, "L2 SL Min Dist")
        next_l2_sl_max = _next_l2_opt(self._l2_sl_max_dist, l2_sl_max_dist, clear_l2_sl_max_dist, "L2 SL Max Dist")
        next_l2_tp_floor = _next_l2_opt(self._l2_tp_floor, l2_tp_floor, clear_l2_tp_floor, "L2 TP Floor")
        next_l2_tp_ceil = _next_l2_opt(self._l2_tp_ceiling, l2_tp_ceiling, clear_l2_tp_ceiling, "L2 TP Ceiling")
        next_l2_max_sl_atr = _next_l2_opt(self._l2_max_sl_atr, l2_max_sl_atr, clear_l2_max_sl_atr, "L2 Max SL ATR", digits=2)
        next_l2_max_sl_chase = _next_l2_opt(self._l2_max_sl_chase_atr, l2_max_sl_chase_atr, clear_l2_max_sl_chase_atr, "L2 Max SL Chase ATR", digits=2)
        next_l2_excl_htf = (
            None
            if clear_l2_exclude_htf_swing
            else (bool(l2_exclude_htf_swing) if l2_exclude_htf_swing is not None else self._l2_exclude_htf_swing_override)
        )

        prof_l2 = get_symbol_profile(self.symbol)
        rprof_l2 = get_risk_profile(self.symbol)
        eff_l2_sl_min = next_l2_sl_min if next_l2_sl_min is not None else (getattr(prof_l2, "l2_sl_min_dist", None) if prof_l2 else None)
        eff_l2_sl_max = next_l2_sl_max if next_l2_sl_max is not None else (getattr(prof_l2, "l2_sl_max_dist", None) if prof_l2 else None)
        if eff_l2_sl_min is None:
            eff_l2_sl_min = float(rprof_l2.abs_min_dist)
        if eff_l2_sl_max is None:
            eff_l2_sl_max = float(rprof_l2.max_dist)
        if eff_l2_sl_min > eff_l2_sl_max:
            raise ValueError(f"L2 SL Min Dist ({eff_l2_sl_min}) không được lớn hơn L2 SL Max Dist ({eff_l2_sl_max}).")

        eff_l2_tp_floor = next_l2_tp_floor if next_l2_tp_floor is not None else (getattr(prof_l2, "l2_tp_floor", None) if prof_l2 else None)
        eff_l2_tp_ceil = next_l2_tp_ceil if next_l2_tp_ceil is not None else (getattr(prof_l2, "l2_tp_ceiling", None) if prof_l2 else None)
        if eff_l2_tp_floor is None:
            eff_l2_tp_floor = float(rprof_l2.tp_floor)
        if eff_l2_tp_ceil is None:
            eff_l2_tp_ceil = float(rprof_l2.tp_ceiling)
        if eff_l2_tp_floor > eff_l2_tp_ceil:
            raise ValueError(f"L2 TP Floor ({eff_l2_tp_floor}) không được lớn hơn L2 TP Ceiling ({eff_l2_tp_ceil}).")

        eff_l2_sl_atr = next_l2_max_sl_atr if next_l2_max_sl_atr is not None else (getattr(prof_l2, "l2_max_sl_atr", None) if prof_l2 else None)
        eff_l2_chase_atr = next_l2_max_sl_chase if next_l2_max_sl_chase is not None else (getattr(prof_l2, "l2_max_sl_chase_atr", None) if prof_l2 else None)
        if eff_l2_sl_atr is None:
            eff_l2_sl_atr = float(MAX_SL_ATR_L2)
        if eff_l2_chase_atr is None:
            eff_l2_chase_atr = float(MAX_SL_CHASE_ATR_L2)
        if eff_l2_sl_atr > eff_l2_chase_atr:
            raise ValueError(f"L2 Max SL ATR ({eff_l2_sl_atr}) không được lớn hơn L2 Max SL Chase ATR ({eff_l2_chase_atr}).")

        next_l2_live = self._l2_live_mode
        if l2_live_mode is not None:
            next_l2_live = bool(l2_live_mode)
            if next_l2_live != self._l2_live_mode and self._has_open_flow_position_in_mode(
                is_l2=True, live_mode=self._l2_live_mode
            ):
                cur_lbl = "LIVE MT5" if self._l2_live_mode else "Paper"
                raise ValueError(
                    f"{self.symbol} {self._public_flow_label(True)}: Đang có vị thế {cur_lbl} mở — "
                    "hãy đóng vị thế trước khi đổi chế độ Paper/Live."
                )
            if next_l2_live and _verify_live:
                self._ensure_live_ready_for_switch()

        self._l2_buffer_atr_mult = next_buf
        self._l2_swing_left = next_swing
        self._max_penetration_atr = next_pen
        self._min_wick_body_ratio = next_wick
        self._eqh_tolerance_atr = next_eqh
        self._l2_min_penetration_atr = next_min_pen
        self._l2_primary_rr = next_prim_rr
        self._l2_min_opposing_rr = next_min_opp
        self._l2_max_opposing_rr = next_max_opp
        self._l2_min_pool_score = next_pool_score
        if l2_enabled is not None:
            self._l2_enabled = bool(l2_enabled) and self._is_l2_profile_enabled()
        if l2_live_mode is not None:
            self._l2_live_mode = next_l2_live
            self._ready_to_open = None
            self._l2_ready_to_open = None
            self._l2_live_ready_to_open = None
        if clear_l2_allow_counter_setup:
            self._l2_allow_counter_setup = None
        elif l2_allow_counter_setup is not None:
            self._l2_allow_counter_setup = bool(l2_allow_counter_setup)
        self._l2_sl_min_dist = next_l2_sl_min
        self._l2_sl_max_dist = next_l2_sl_max
        self._l2_tp_floor = next_l2_tp_floor
        self._l2_tp_ceiling = next_l2_tp_ceil
        self._l2_max_sl_atr = next_l2_max_sl_atr
        self._l2_max_sl_chase_atr = next_l2_max_sl_chase
        self._l2_exclude_htf_swing_override = next_l2_excl_htf
        self._sync_effective_overrides()

        matched_preset = "custom"
        for p_name, p_cfg in TIMEFRAME_PRESETS.items():
            if p_name != "custom" and p_cfg["trigger"] == next_trig and p_cfg["setup"] == next_setup and p_cfg["macro"] == next_macro:
                matched_preset = p_name
                break
        if l2_timeframe_preset and l2_timeframe_preset in TIMEFRAME_PRESETS and l2_timeframe_preset != "custom":
            matched_preset = l2_timeframe_preset

        self._l2_timeframe_preset = matched_preset
        self._l2_trigger_timeframe = next_trig
        self._l2_setup_timeframe = next_setup
        self._l2_macro_timeframe = next_macro

        if tf_changed:
            self._l2_ready_to_open = None
            self._l2_live_ready_to_open = None
            self._l2_last_trigger_at = None
            self._sync_rates_from_mt5_or_store(self.symbol)
            needed = {next_trig, next_setup, next_macro}
            if not self._ticks.empty:
                recent_ticks = self._ticks.tail(20_000) if len(self._ticks) > 20_000 else self._ticks
                for tf in needed:
                    if tf not in self._frames or self._frames[tf].empty:
                        self._frames[tf] = resample_ticks(recent_ticks, tf).tail(300).reset_index(drop=True)
            now_msc = (
                self._last_quote.time_msc
                if self._last_quote is not None
                else int(datetime.now(timezone.utc).timestamp() * 1000)
            )
            self._warm_up_closed_frames(now_msc)

        self._persist_state()
        return self.status()

    def sync_from_db_if_changed(self) -> bool:
        try:
            state = self.store.get_auto_state(self.symbol)
            new_disp = round(float(getattr(state, "displacement_mult", 0.5) or 0.5), 2)
            new_buf = round(float(getattr(state, "buffer_atr_mult", 0.8) or 0.8), 2)
            new_swing = int(getattr(state, "swing_left", 2) or 2)
            new_pen = round(float(getattr(state, "max_penetration_atr", 1.0) or 1.0), 2)
            new_wick = round(float(getattr(state, "min_wick_body_ratio", 1.2) or 1.2), 2)
            new_eqh = round(float(getattr(state, "eqh_tolerance_atr", 0.12) or 0.12), 3)
            new_trig = str(getattr(state, "trigger_tf", "3min") or "3min").strip()
            new_setup = str(getattr(state, "setup_tf", "9min") or "9min").strip()
            new_macro = str(getattr(state, "macro_tf", "1h") or "1h").strip()
            new_base_eq = getattr(state, "baseline_equity", None)
            new_base_dt = getattr(state, "baseline_date", None)
            new_bypass = bool(getattr(state, "bypass_daily_loss", False))

            baseline_changed = (
                new_base_eq != self._baseline_equity
                or new_base_dt != self._baseline_date
                or new_bypass != self._bypass_daily_loss
            )
            if baseline_changed:
                self._baseline_equity = new_base_eq
                self._baseline_date = new_base_dt
                self._bypass_daily_loss = new_bypass
                if self._entry_block_reason and any(
                    kw in self._entry_block_reason.casefold()
                    for kw in ("loss limit", "daily baseline", "circuit breaker")
                ):
                    self._entry_block_reason = None
                logger.info(
                    "[%s] Tự động hot-reload baseline vốn từ DB vào Live Engine: baseline_equity=%s, baseline_date=%s, bypass=%s",
                    self.symbol, new_base_eq, new_base_dt, new_bypass,
                )

            new_l2_enabled = bool(getattr(state, "l2_enabled", True)) and self._is_l2_profile_enabled()
            new_l2_preset = str(getattr(state, "l2_timeframe_preset", None) or getattr(state, "timeframe_preset", "3m_9m_1h") or "3m_9m_1h").strip()
            new_l2_trig = str(getattr(state, "l2_trigger_tf", None) or new_trig).strip()
            new_l2_setup = str(getattr(state, "l2_setup_tf", None) or new_setup).strip()
            new_l2_macro = str(getattr(state, "l2_macro_tf", None) or new_macro).strip()
            new_l2_buf = round(float(getattr(state, "l2_buffer_atr_mult", new_buf) or new_buf), 2)
            new_l2_swing = int(getattr(state, "l2_swing_left", new_swing) or new_swing)
            raw_l2_min_pen = getattr(state, "l2_min_penetration_atr", None)
            new_l2_min_pen = round(
                float(MIN_SWEEP_PENETRATION_ATR if raw_l2_min_pen is None else raw_l2_min_pen),
                4,
            )
            new_l2_prim_rr = round(float(getattr(state, "l2_primary_rr", PRIMARY_RR) or PRIMARY_RR), 2)
            new_l2_min_opp_rr = round(float(getattr(state, "l2_min_opposing_rr", MIN_OPPOSING_RR) or MIN_OPPOSING_RR), 2)
            new_l2_max_opp_rr = round(float(getattr(state, "l2_max_opposing_rr", MAX_OPPOSING_RR) or MAX_OPPOSING_RR), 2)
            l2_pool_raw = getattr(state, "l2_min_pool_score", None)
            _prof_l2_pool_sync = getattr(get_symbol_profile(self.symbol), "l2_default_min_pool_score", None)
            new_l2_pool = (
                round(float(l2_pool_raw), 2)
                if l2_pool_raw is not None
                else (round(float(_prof_l2_pool_sync), 2) if _prof_l2_pool_sync is not None else None)
            )
            l2_counter_raw = getattr(state, "l2_allow_counter_setup", None)
            new_l2_counter = None if l2_counter_raw is None else bool(l2_counter_raw)
            l1_live_raw = getattr(state, "l1_live_mode", None)
            _sym_prof_sync = get_symbol_profile(self.symbol)
            new_l1_live = self._is_l1_profile_enabled() and (
                bool(l1_live_raw)
                if l1_live_raw is not None
                else bool(getattr(_sym_prof_sync, "l1_live_mode", False))
            )
            l1_live_changed = new_l1_live != getattr(self, "_l1_live_mode", False)
            if l1_live_changed:
                if self._has_open_flow_position_in_mode(is_l2=False, live_mode=self._l1_live_mode):
                    now_m = _time.monotonic()
                    if (now_m - getattr(self, "_last_mode_sync_warn_mono", -1e9)) >= 300.0:
                        self._last_mode_sync_warn_mono = now_m
                        logger.warning(
                            "[%s] Từ chối hot-reload đổi L1 live_mode (%s -> %s) từ DB vì đang còn vị thế mở.",
                            self.symbol, self._l1_live_mode, new_l1_live,
                        )
                    l1_live_changed = False
                else:
                    self._l1_live_mode = new_l1_live

            l2_live_raw = getattr(state, "l2_live_mode", None)
            new_l2_live = self._is_l2_profile_enabled() and (
                bool(l2_live_raw)
                if l2_live_raw is not None
                else bool(getattr(_sym_prof_sync, "l2_live_mode", False))
            )
            if new_l2_live != self._l2_live_mode and self._has_open_flow_position_in_mode(
                is_l2=True, live_mode=self._l2_live_mode
            ):
                now_m = _time.monotonic()
                if (now_m - getattr(self, "_last_l2_mode_sync_warn_mono", -1e9)) >= 300.0:
                    self._last_l2_mode_sync_warn_mono = now_m
                    logger.warning(
                        "[%s] Từ chối hot-reload đổi L2 live_mode (%s -> %s) từ DB vì đang còn vị thế mở.",
                        self.symbol, self._l2_live_mode, new_l2_live,
                    )
                new_l2_live = self._l2_live_mode

            new_l2_sl_min = round(float(state.l2_sl_min_dist), 5) if getattr(state, "l2_sl_min_dist", None) is not None else None
            new_l2_sl_max = round(float(state.l2_sl_max_dist), 5) if getattr(state, "l2_sl_max_dist", None) is not None else None
            new_l2_tp_floor = round(float(state.l2_tp_floor), 5) if getattr(state, "l2_tp_floor", None) is not None else None
            new_l2_tp_ceil = round(float(state.l2_tp_ceiling), 5) if getattr(state, "l2_tp_ceiling", None) is not None else None
            new_l2_max_sl_atr = round(float(state.l2_max_sl_atr), 2) if getattr(state, "l2_max_sl_atr", None) is not None else None
            new_l2_max_sl_chase = round(float(state.l2_max_sl_chase_atr), 2) if getattr(state, "l2_max_sl_chase_atr", None) is not None else None
            l2_eh_raw = getattr(state, "l2_exclude_htf_swing", None)
            new_l2_excl_htf = None if l2_eh_raw is None else bool(l2_eh_raw)

            new_rr_ov = round(float(state.primary_rr), 2) if getattr(state, "primary_rr", None) is not None else None
            new_chase_ov = round(float(state.max_chase_atr), 2) if getattr(state, "max_chase_atr", None) is not None else None
            new_mss_body_ov = round(float(state.max_mss_body_atr), 2) if getattr(state, "max_mss_body_atr", None) is not None else None
            new_l1_sl_min = round(float(state.l1_sl_min_dist), 5) if getattr(state, "l1_sl_min_dist", None) is not None else None
            new_l1_sl_max = round(float(state.l1_sl_max_dist), 5) if getattr(state, "l1_sl_max_dist", None) is not None else None
            new_l1_tp_floor = round(float(state.l1_tp_floor), 5) if getattr(state, "l1_tp_floor", None) is not None else None
            new_l1_tp_ceil = round(float(state.l1_tp_ceiling), 5) if getattr(state, "l1_tp_ceiling", None) is not None else None
            new_l1_max_sl_atr = round(float(state.l1_max_sl_atr), 2) if getattr(state, "l1_max_sl_atr", None) is not None else None
            new_l1_max_sl_chase = round(float(state.l1_max_sl_chase_atr), 2) if getattr(state, "l1_max_sl_chase_atr", None) is not None else None
            l1_ob_raw = getattr(state, "l1_ob_only", None)
            new_l1_ob = None if l1_ob_raw is None else bool(l1_ob_raw)
            l1_al_raw = getattr(state, "l1_align_setup", None)
            new_l1_align = None if l1_al_raw is None else bool(l1_al_raw)
            l1_ln_raw = getattr(state, "l1_london_ny_only", None)
            new_l1_lon_ny = None if l1_ln_raw is None else bool(l1_ln_raw)

            l2_changed = (
                new_l2_enabled != self._l2_enabled
                or new_l2_live != self._l2_live_mode
                or new_l2_preset != self._l2_timeframe_preset
                or new_l2_trig != self._l2_trigger_timeframe
                or new_l2_setup != self._l2_setup_timeframe
                or new_l2_macro != self._l2_macro_timeframe
                or new_l2_buf != self._l2_buffer_atr_mult
                or new_l2_swing != self._l2_swing_left
                or new_pen != self._max_penetration_atr
                or new_wick != self._min_wick_body_ratio
                or new_eqh != self._eqh_tolerance_atr
                or new_l2_min_pen != self._l2_min_penetration_atr
                or new_l2_prim_rr != self._l2_primary_rr
                or new_l2_min_opp_rr != self._l2_min_opposing_rr
                or new_l2_max_opp_rr != self._l2_max_opposing_rr
                or new_l2_pool != self._l2_min_pool_score
                or new_l2_counter != self._l2_allow_counter_setup
                or new_l2_sl_min != self._l2_sl_min_dist
                or new_l2_sl_max != self._l2_sl_max_dist
                or new_l2_tp_floor != self._l2_tp_floor
                or new_l2_tp_ceil != self._l2_tp_ceiling
                or new_l2_max_sl_atr != self._l2_max_sl_atr
                or new_l2_max_sl_chase != self._l2_max_sl_chase_atr
                or new_l2_excl_htf != self._l2_exclude_htf_swing_override
            )
            if l2_changed:
                self.set_l2_config(
                    l2_enabled=new_l2_enabled,
                    l2_live_mode=new_l2_live,
                    _verify_live=False,
                    l2_timeframe_preset=new_l2_preset,
                    l2_trigger_tf=new_l2_trig,
                    l2_setup_tf=new_l2_setup,
                    l2_macro_tf=new_l2_macro,
                    l2_buffer_atr_mult=new_l2_buf,
                    l2_swing_left=new_l2_swing,
                    max_penetration_atr=new_pen,
                    min_wick_body_ratio=new_wick,
                    eqh_tolerance_atr=new_eqh,
                    l2_min_penetration_atr=new_l2_min_pen,
                    l2_primary_rr=new_l2_prim_rr,
                    l2_min_opposing_rr=new_l2_min_opp_rr,
                    l2_max_opposing_rr=new_l2_max_opp_rr,
                    l2_min_pool_score=new_l2_pool,
                    clear_l2_min_pool_score=(new_l2_pool is None),
                    l2_allow_counter_setup=new_l2_counter,
                    clear_l2_allow_counter_setup=(new_l2_counter is None),
                    l2_sl_min_dist=new_l2_sl_min,
                    clear_l2_sl_min_dist=(new_l2_sl_min is None),
                    l2_sl_max_dist=new_l2_sl_max,
                    clear_l2_sl_max_dist=(new_l2_sl_max is None),
                    l2_tp_floor=new_l2_tp_floor,
                    clear_l2_tp_floor=(new_l2_tp_floor is None),
                    l2_tp_ceiling=new_l2_tp_ceil,
                    clear_l2_tp_ceiling=(new_l2_tp_ceil is None),
                    l2_max_sl_atr=new_l2_max_sl_atr,
                    clear_l2_max_sl_atr=(new_l2_max_sl_atr is None),
                    l2_max_sl_chase_atr=new_l2_max_sl_chase,
                    clear_l2_max_sl_chase_atr=(new_l2_max_sl_chase is None),
                    l2_exclude_htf_swing=new_l2_excl_htf,
                    clear_l2_exclude_htf_swing=(new_l2_excl_htf is None),
                )

            params_changed = (
                new_disp != self._displacement_mult
                or new_buf != self._buffer_atr_mult
                or new_swing != self._swing_left
                or new_rr_ov != self._primary_rr_override
                or new_chase_ov != self._max_chase_atr_override
                or new_mss_body_ov != self._max_mss_body_atr_override
                or new_l1_sl_min != self._l1_sl_min_dist
                or new_l1_sl_max != self._l1_sl_max_dist
                or new_l1_tp_floor != self._l1_tp_floor
                or new_l1_tp_ceil != self._l1_tp_ceiling
                or new_l1_max_sl_atr != self._l1_max_sl_atr
                or new_l1_max_sl_chase != self._l1_max_sl_chase_atr
                or new_l1_ob != self._l1_ob_only
                or new_l1_align != self._l1_align_setup
                or new_l1_lon_ny != self._l1_london_ny_only
            )
            tf_changed = (
                new_trig != self._trigger_timeframe
                or new_setup != self._setup_timeframe
                or new_macro != self._macro_timeframe
            )

            if not params_changed and not tf_changed:
                return baseline_changed or l2_changed or l1_live_changed

            has_auto_pos = self._has_open_l1_position()

            if has_auto_pos and tf_changed:
                if params_changed:
                    self._displacement_mult = new_disp
                    self._buffer_atr_mult = new_buf
                    self._swing_left = new_swing
                    self._max_penetration_atr = new_pen
                    self._min_wick_body_ratio = new_wick
                    self._eqh_tolerance_atr = new_eqh
                    self._primary_rr_override = new_rr_ov
                    self._max_chase_atr_override = new_chase_ov
                    self._max_mss_body_atr_override = new_mss_body_ov
                    self._l1_sl_min_dist = new_l1_sl_min
                    self._l1_sl_max_dist = new_l1_sl_max
                    self._l1_tp_floor = new_l1_tp_floor
                    self._l1_tp_ceiling = new_l1_tp_ceil
                    self._l1_max_sl_atr = new_l1_max_sl_atr
                    self._l1_max_sl_chase_atr = new_l1_max_sl_chase
                    self._l1_ob_only = new_l1_ob
                    self._l1_align_setup = new_l1_align
                    self._l1_london_ny_only = new_l1_lon_ny
                    self._sync_effective_overrides()
                    logger.info(
                        "[%s] Tự động hot-reload tham số từ DB (giữ nguyên TF vì có vị thế mở): Disp=%.2fx, SL_Buffer=%.2fx, Swing=%d, RR=%.2f, SL=[%s..%s], TP=[%s..%s]",
                        self.symbol, new_disp, new_buf, new_swing, self._primary_rr, new_l1_sl_min, new_l1_sl_max, new_l1_tp_floor, new_l1_tp_ceil,
                    )
                    return True
                return False

            self.set_custom_timeframes(
                trigger_tf=new_trig,
                setup_tf=new_setup,
                macro_tf=new_macro,
                displacement_mult=new_disp,
                buffer_atr_mult=new_buf,
                swing_left=new_swing,
                max_penetration_atr=new_pen,
                min_wick_body_ratio=new_wick,
                eqh_tolerance_atr=new_eqh,
                primary_rr=new_rr_ov,
                clear_primary_rr=(new_rr_ov is None),
                max_chase_atr=new_chase_ov,
                clear_max_chase_atr=(new_chase_ov is None),
                max_mss_body_atr=new_mss_body_ov,
                clear_max_mss_body_atr=(new_mss_body_ov is None),
                l1_sl_min_dist=new_l1_sl_min,
                clear_l1_sl_min_dist=(new_l1_sl_min is None),
                l1_sl_max_dist=new_l1_sl_max,
                clear_l1_sl_max_dist=(new_l1_sl_max is None),
                l1_tp_floor=new_l1_tp_floor,
                clear_l1_tp_floor=(new_l1_tp_floor is None),
                l1_tp_ceiling=new_l1_tp_ceil,
                clear_l1_tp_ceiling=(new_l1_tp_ceil is None),
                l1_max_sl_atr=new_l1_max_sl_atr,
                clear_l1_max_sl_atr=(new_l1_max_sl_atr is None),
                l1_max_sl_chase_atr=new_l1_max_sl_chase,
                clear_l1_max_sl_chase_atr=(new_l1_max_sl_chase is None),
                l1_ob_only=new_l1_ob,
                clear_l1_ob_only=(new_l1_ob is None),
                l1_align_setup=new_l1_align,
                clear_l1_align_setup=(new_l1_align is None),
                l1_london_ny_only=new_l1_lon_ny,
                clear_l1_london_ny_only=(new_l1_lon_ny is None),
            )
            logger.info(
                "[%s] Tự động hot-reload cấu hình mới từ DB vào Live Engine: %s/%s/%s, Disp=%.2fx, SL_Buffer=%.2fx, Swing=%d, RR=%.2f",
                self.symbol, new_trig, new_setup, new_macro, new_disp, new_buf, new_swing, self._primary_rr,
            )
            return True
        except Exception as exc:
            now_m = _time.monotonic()
            if (now_m - getattr(self, "_last_db_sync_warn_mono", -1e9)) >= 300.0:
                self._last_db_sync_warn_mono = now_m
                logger.warning("[%s] Lỗi tự động đồng bộ cấu hình từ DB: %s", self.symbol, exc)
            return False

    def _is_forex_l2_only_symbol(self) -> bool:
        return is_forex_l2_only_symbol(self.symbol)

    def _is_l1_profile_enabled(self) -> bool:
        prof = get_symbol_profile(self.symbol)
        return bool(prof.enable_luong_1 if prof is not None else True)

    def _is_l2_profile_enabled(self) -> bool:
        prof = get_symbol_profile(self.symbol)
        return bool(prof.enable_luong_2 if prof is not None else True)

    def _is_l1_ob_only_symbol(self) -> bool:
        if self._l1_ob_only is not None:
            return bool(self._l1_ob_only)
        prof = get_symbol_profile(self.symbol)
        return bool(prof is not None and prof.l1_ob_only)

    def _is_l1_composite_poi_symbol(self) -> bool:
        prof = get_symbol_profile(self.symbol)
        return bool(prof is not None and getattr(prof, "l1_composite_poi", False))

    def _allowed_l1_zone_kinds(self) -> set[str] | None:
        return allowed_l1_zone_kinds(
            ob_only=self._is_l1_ob_only_symbol(),
            composite_poi=self._is_l1_composite_poi_symbol(),
        )

    def _requires_l1_setup_alignment(self) -> bool:
        if self._l1_align_setup is not None:
            return bool(self._l1_align_setup)
        prof = get_symbol_profile(self.symbol)
        return bool(prof is not None and getattr(prof, "l1_align_setup", False))

    def _requires_l1_london_ny_only(self) -> bool:
        if self._l1_london_ny_only is not None:
            return bool(self._l1_london_ny_only)
        prof = get_symbol_profile(self.symbol)
        return bool(prof is not None and getattr(prof, "l1_london_ny_only", False))

    def _requires_l1_trigger_invalidation(self) -> bool:
        prof = get_symbol_profile(self.symbol)
        return bool(prof is not None and getattr(prof, "l1_trigger_invalidation", False))

    def _requires_l2_london_ny_only(self) -> bool:
        prof = get_symbol_profile(self.symbol)
        return bool(prof is not None and getattr(prof, "l2_london_ny_only", False))

    def _l1_max_macro_e21_counter_atr(self) -> float | None:
        prof = get_symbol_profile(self.symbol)
        val = getattr(prof, "l1_max_macro_e21_counter_atr", None) if prof is not None else None
        return float(val) if val is not None else None

    def _allows_l2_counter_setup(self) -> bool:
        if self._l2_allow_counter_setup is not None:
            return bool(self._l2_allow_counter_setup)
        prof = get_symbol_profile(self.symbol)
        return bool(prof.allow_l2_counter_setup) if prof is not None else True

    def _flow_sl_tp_overrides(self, is_l2: bool) -> dict[str, float | None]:
        prof = get_symbol_profile(self.symbol)
        prefix = "l2_" if is_l2 else "l1_"

        def _pick(field: str) -> float | None:
            db_v = getattr(self, f"_{prefix}{field}", None)
            if db_v is not None:
                return float(db_v)
            if prof is not None:
                pv = getattr(prof, f"{prefix}{field}", None)
                if pv is not None:
                    return float(pv)
            return None

        return {
            "buffer_cap_atr": getattr(prof, f"{prefix}buffer_cap_atr", None) if prof is not None else None,
            "sl_min_dist": _pick("sl_min_dist"),
            "sl_max_dist": _pick("sl_max_dist"),
            "max_sl_atr": _pick("max_sl_atr"),
            "max_sl_chase_atr": _pick("max_sl_chase_atr"),
            "tp_floor": _pick("tp_floor"),
            "tp_ceiling": _pick("tp_ceiling"),
        }

    def _is_l2_enabled(self) -> bool:
        if not ENABLE_LUONG_2 or not self._l2_enabled:
            return False
        prof = get_symbol_profile(self.symbol)
        return bool(prof.enable_luong_2 if prof is not None else True)

    def _is_btc_symbol(self) -> bool:
        return "BTC" in self.symbol.strip().upper()

    def _is_jpy_symbol(self) -> bool:
        return "USDJPY" in self.symbol.strip().upper()

    def _is_xau_symbol(self) -> bool:
        s = self.symbol.strip().upper()
        return "XAU" in s or "GOLD" in s

    def _primary_origin_for_flow(self, is_l2: bool) -> str:
        return core_slot_primary_origin(self.symbol, 2 if is_l2 else 1)

    def _matching_origins_for_flow(self, is_l2: bool) -> tuple[str, ...]:
        return core_slot_matching_origins(self.symbol, 2 if is_l2 else 1)

    def _public_flow_label(self, is_l2: bool) -> str:
        return core_slot_flow_id(self.symbol, 2 if is_l2 else 1)

    def _is_l2_flow_label(self, flow: object) -> bool:
        up = str(flow or "").strip().upper()
        return bool(up) and up in {self._public_flow_label(True), "L2"}

    def _is_l1_flow_label(self, flow: object) -> bool:
        up = str(flow or "").strip().upper()
        return bool(up) and up in {self._public_flow_label(False), "L1"}

    def _executor_is_live(self) -> bool:
        return hasattr(self.executor, "live_account_snapshot")

    def _live_status_pair(self) -> tuple[bool, str | None]:
        if self._live_blocked_reason:
            return False, str(self._live_blocked_reason)
        if not self._executor_is_live():
            return False, None
        snap = self.executor.live_account_snapshot()
        if isinstance(snap, dict) and "ok" in snap:
            if snap.get("ok"):
                return True, None
            err = str(snap.get("error") or LIVE_NOT_RUNNING_REASON)
            return False, f"Không đọc được tài khoản MT5: {err}"
        return True, None

    def _ensure_live_ready_for_switch(self) -> None:
        if not self._executor_is_live():
            raise ValueError(LIVE_NOT_RUNNING_REASON)
        ensure_fn = getattr(self.executor, "ensure_ready", None)
        if callable(ensure_fn):
            res = ensure_fn()
            if isinstance(res, tuple) and len(res) == 2:
                ok, err = bool(res[0]), res[1]
                self._live_blocked_reason = None if ok else str(err or LIVE_NOT_RUNNING_REASON)
                if not ok:
                    raise ValueError(f"Không thể bật LIVE MT5: {self._live_blocked_reason}")
        ok, err = self._live_status_pair()
        if not ok:
            raise ValueError(f"Không thể bật LIVE MT5: {err or LIVE_NOT_RUNNING_REASON}")

    def _uses_isolated_l1_paper(self) -> bool:
        return bool(
            (not getattr(self, "_l1_live_mode", False))
            and self._l1_executor is not None
            and self._l1_store is not None
        )

    def _uses_isolated_l2_paper(self) -> bool:
        return bool(
            L2_PAPER_MODE
            and (not getattr(self, "_l2_live_mode", False))
            and self._l2_executor is not None
            and self._l2_store is not None
        )

    def _baseline_executor_and_store(self) -> tuple[AutoPaperExecutor, PaperStore, bool]:
        l2_live_active = self._is_l2_enabled() and not self._uses_isolated_l2_paper()
        live_ready = (not self._executor_is_live()) or self._live_status_pair()[0]
        use_iso_l1 = (
            self._is_l1_profile_enabled()
            and self._uses_isolated_l1_paper()
            and self._l1_executor is not None
            and self._l1_store is not None
            and not (l2_live_active and live_ready)
        )
        if use_iso_l1:
            assert self._l1_executor is not None and self._l1_store is not None
            return self._l1_executor, self._l1_store, True
        use_iso_l2 = (
            (not self._is_l1_profile_enabled())
            and self._is_l2_enabled()
            and self._uses_isolated_l2_paper()
            and self._l2_executor is not None
            and self._l2_store is not None
        )
        if use_iso_l2:
            assert self._l2_executor is not None and self._l2_store is not None
            return self._l2_executor, self._l2_store, True
        return self.executor, self.store, False

    def _flow_mode_info(self, *, enabled: bool, requested_live: bool, has_isolated_paper: bool) -> dict[str, object]:
        if not enabled:
            return compute_effective_mode(enabled=False, requested_live=requested_live, live_ready=False)
        if not requested_live:
            from .live_trading import LiveMT5TradingService
            if isinstance(self.executor, LiveMT5TradingService) and not has_isolated_paper:
                return {
                    "requested_mode": "paper",
                    "effective_mode": BLOCKED,
                    "reason": "Thiếu Paper executor cô lập cho luồng này (chống trộn DB Live).",
                }
            return compute_effective_mode(enabled=True, requested_live=False, live_ready=False)
        live_ok, live_err = self._live_status_pair()
        return compute_effective_mode(
            enabled=True,
            requested_live=True,
            live_ready=live_ok,
            blocked_reason=live_err if not live_ok else None,
        )

    def _l1_mode_info(self) -> dict[str, object]:
        return self._flow_mode_info(
            enabled=bool(self._is_l1_profile_enabled()) and bool(self._enabled) and not bool(self._paused),
            requested_live=bool(getattr(self, "_l1_live_mode", False)),
            has_isolated_paper=(self._l1_executor is not None and self._l1_store is not None),
        )

    def _l2_mode_info(self) -> dict[str, object]:
        return self._flow_mode_info(
            enabled=bool(self._is_l2_enabled()),
            requested_live=bool(getattr(self, "_l2_live_mode", False)),
            has_isolated_paper=(self._l2_executor is not None and self._l2_store is not None),
        )

    def _execution_block_reason(self, is_l2: bool) -> str | None:
        info = self._l2_mode_info() if is_l2 else self._l1_mode_info()
        if info["effective_mode"] == BLOCKED:
            return f"Execution blocked: {info['reason']}"
        return None

    def _sync_primary_setup(self) -> None:
        if not self._setup_stack:
            self._setup = None
            return
        retests = [s for s in self._setup_stack if s.stage == "retest"]
        if retests:
            retests.sort(
                key=lambda s: (
                    not s.has_ob_fvg_overlap,
                    s.dr_pos if s.zone.side == "buy" else -s.dr_pos,
                )
            )
            self._setup = retests[0]
        else:
            cands = sorted(self._setup_stack, key=lambda s: pd.Timestamp(s.zone.formed_at), reverse=True)
            self._setup = cands[0]

    def pause(self) -> AutoTradingStatus:
        self._paused = True
        return self.status()

    def resume(self) -> AutoTradingStatus:
        self._paused = False
        self._entry_block_reason = self._recovery_block_reason()
        return self.status()

    def status(self) -> AutoTradingStatus:
        day_pnl: Decimal | None = None
        loss_limit: Decimal | None = None
        baseline_blocked = bool(
            self._entry_block_reason
            and str(self._entry_block_reason).startswith("Daily baseline unavailable:")
        )
        if self._baseline_equity is not None and not baseline_blocked:
            loss_limit = self._baseline_equity * DAILY_LOSS_FRACTION
            try:
                pnl_exec, _, _ = self._baseline_executor_and_store()
                day_pnl = pnl_exec.current_equity() - self._baseline_equity
            except Exception:
                pass

        if self._bypass_daily_loss and self._entry_block_reason and "daily loss" in self._entry_block_reason.casefold():
            self._entry_block_reason = None
        reason = self._entry_block_reason or self._recovery_block_reason()
        if self._bypass_daily_loss and reason and "daily loss" in reason.casefold():
            reason = None
        _l1_info = self._l1_mode_info()
        _l2_info = self._l2_mode_info()
        if not self._is_l1_profile_enabled() and not self._is_l2_profile_enabled():
            mode: Literal["off", "running", "paused", "blocked"] = "off"
            reason = None
        elif not self._enabled or not self._is_l1_profile_enabled():
            mode = "blocked" if reason else "off"
        elif self._paused:
            mode = "paused"
        elif reason or _l1_info["effective_mode"] == BLOCKED:
            mode = "blocked"
            if not reason and _l1_info.get("reason"):
                reason = str(_l1_info["reason"])
        else:
            mode = "running"
        history_status = self._current_history_status()

        sym_up = self.symbol.strip().upper()
        atr_dec = (
            2
            if any(k in sym_up for k in ("BTC", "XAU", "GOLD", "USTEC", "NAS100"))
            else (3 if any(k in sym_up for k in ("JPY", "USOIL", "WTI")) else 5)
        )
        trigger_atr: float | None = None
        frame_trigger = self._frames.get(self._trigger_tf)
        if frame_trigger is not None and not frame_trigger.empty and len(frame_trigger) >= 14:
            try:
                atr_series = atr(frame_trigger, period=14)
                if not atr_series.empty and pd.notna(atr_series.iloc[-1]):
                    trigger_atr = round(float(atr_series.iloc[-1]), atr_dec)
            except Exception:
                pass

        setup_atr: float | None = None
        frame_setup = self._frames.get(self._setup_tf)
        if frame_setup is not None and not frame_setup.empty and len(frame_setup) >= 14:
            try:
                atr_s_series = atr(frame_setup, period=14)
                if not atr_s_series.empty and pd.notna(atr_s_series.iloc[-1]):
                    setup_atr = round(float(atr_s_series.iloc[-1]), atr_dec)
            except Exception:
                pass

        disp_thresh = (
            round(trigger_atr * self._displacement_mult, atr_dec)
            if trigger_atr is not None
            else None
        )

        poi_status: str | None = None
        if not self._is_l1_profile_enabled() and not self._is_l2_profile_enabled():
            poi_status = "Chuyên biệt Luồng Chuyên Hóa (Tắt L1 & L2)"
        elif self._is_forex_l2_only_symbol():
            poi_status = "Chuyên biệt Luồng 2 (Tắt L1 chống nhiễu FX)"
        elif self._setup is not None:
            zone = self._setup.zone
            extra_stack = max(0, len(self._setup_stack) - 1)
            stack_tag = f" (+{extra_stack} POI tầng sâu)" if extra_stack > 0 else ""
            overlap_tag = " [OB+FVG]" if getattr(self._setup, "has_ob_fvg_overlap", False) else ""
            poi_status = f"{self._setup.stage.upper()}: {zone.kind.upper()}{overlap_tag} [{zone.lower:.{atr_dec}f} - {zone.upper:.{atr_dec}f}]{stack_tag}"
        else:
            poi_status = "idle (Chưa có Fresh OB/FVG)"

        sym_prof = get_symbol_profile(self.symbol)
        risk_prof = get_risk_profile(self.symbol)
        plan_prof = get_plan_profile(self.symbol)
        l1_trig_frame = self._frames.get(self._trigger_tf, pd.DataFrame())
        l1_trigger_bias = (
            self._determine_local_bias(l1_trig_frame.tail(80).reset_index(drop=True), swing_left=self._swing_left)
            if not l1_trig_frame.empty and len(l1_trig_frame) >= 6
            else None
        )
        l1_setup_bias = self._local_bias
        l1_macro_bias = self._advisory_h1_bias or self._advisory_h4_bias or self._bias
        if self._uses_independent_l2_timeframes():
            l2_trig_frame = self._frames.get(self._l2_trigger_tf, pd.DataFrame())
            l2_trigger_bias = (
                self._determine_local_bias(l2_trig_frame.tail(80).reset_index(drop=True), swing_left=self._l2_swing_left)
                if not l2_trig_frame.empty and len(l2_trig_frame) >= 6
                else None
            )
            l2_setup_bias = self._l2_local_bias
            l2_macro_bias = self._l2_macro_bias
        else:
            l2_trigger_bias = l1_trigger_bias
            l2_setup_bias = l1_setup_bias
            l2_macro_bias = l1_macro_bias
        l1_ov = self._flow_sl_tp_overrides(False)
        l2_ov = self._flow_sl_tp_overrides(True)
        trading_params: dict[str, object] = {
            "trigger_bias": l1_trigger_bias,
            "setup_bias": l1_setup_bias,
            "macro_bias": l1_macro_bias,
            "l2_trigger_bias": l2_trigger_bias,
            "l2_setup_bias": l2_setup_bias,
            "l2_macro_bias": l2_macro_bias,
            "enable_luong_1": bool(sym_prof.enable_luong_1) if sym_prof is not None else True,
            "l1_ob_only": bool(self._is_l1_ob_only_symbol()),
            "enable_fvg_inducement_shield": bool(sym_prof.enable_fvg_inducement_shield) if sym_prof is not None else True,
            "weekend_require_mss": bool(sym_prof.weekend_require_mss) if sym_prof is not None else False,
            "l1_max_chase_atr": float(self._max_chase_atr),
            "l1_max_mss_body_atr": float(self._max_mss_body_atr),
            "l1_max_sl_atr": float(l1_ov["max_sl_atr"] if l1_ov.get("max_sl_atr") is not None else MAX_SL_ATR_L1),
            "l1_max_sl_chase_atr": float(l1_ov["max_sl_chase_atr"] if l1_ov.get("max_sl_chase_atr") is not None else MAX_SL_CHASE_ATR_L1),
            "l1_discount_pullback_cap": float(L1_DISCOUNT_PULLBACK_CAP),
            "l1_max_prior_touches": int(L1_MAX_PRIOR_TOUCHES),
            "l1_poi_stack_size": int(L1_POI_STACK_SIZE),
            "l1_retest_breathing_atr": float(L1_RETEST_BREATHING_ATR),
            "l1_expire_runaway_atr": float(L1_EXPIRE_RUNAWAY_ATR),
            "l1_allow_sfp_without_mss": bool(L1_ALLOW_SFP_WITHOUT_MSS),
            "l1_align_setup": bool(self._requires_l1_setup_alignment()),
            "l1_london_ny_only": bool(self._requires_l1_london_ny_only()),
            "effective_buffer_cap_atr": float(l1_ov["buffer_cap_atr"] if l1_ov.get("buffer_cap_atr") is not None else EFFECTIVE_BUFFER_CAP_ATR),
            "primary_rr": float(self._primary_rr),
            "min_opposing_rr": float(MIN_OPPOSING_RR),
            "max_opposing_rr": float(MAX_OPPOSING_RR),
            "htf_wall_room_min_rr": 0.6,
            "trade_risk_pct": float(risk_profiles.TRADE_RISK_FRACTION * Decimal("100")),
            "max_open_per_flow": int(risk_profiles.MAX_OPEN_PER_FLOW),
            "break_even_trigger_r": float(risk_profiles.BE_TRIGGER_RR),
            "sl_abs_min_dist": float(l1_ov["sl_min_dist"] if l1_ov.get("sl_min_dist") is not None else risk_prof.abs_min_dist),
            "sl_min_dist": float(l1_ov["sl_min_dist"] if l1_ov.get("sl_min_dist") is not None else risk_prof.min_dist),
            "sl_max_dist": float(l1_ov["sl_max_dist"] if l1_ov.get("sl_max_dist") is not None else risk_prof.max_dist),
            "tp_floor": float(l1_ov["tp_floor"] if l1_ov.get("tp_floor") is not None else risk_prof.tp_floor),
            "tp_ceiling": float(l1_ov["tp_ceiling"] if l1_ov.get("tp_ceiling") is not None else risk_prof.tp_ceiling),
            "l2_effective_buffer_cap_atr": float(l2_ov["buffer_cap_atr"] if l2_ov.get("buffer_cap_atr") is not None else EFFECTIVE_BUFFER_CAP_ATR),
            "l2_sl_abs_min_dist": float(l2_ov["sl_min_dist"] if l2_ov.get("sl_min_dist") is not None else risk_prof.abs_min_dist),
            "l2_sl_min_dist": float(l2_ov["sl_min_dist"] if l2_ov.get("sl_min_dist") is not None else risk_prof.min_dist),
            "l2_sl_max_dist": float(l2_ov["sl_max_dist"] if l2_ov.get("sl_max_dist") is not None else risk_prof.max_dist),
            "l2_tp_floor": float(l2_ov["tp_floor"] if l2_ov.get("tp_floor") is not None else risk_prof.tp_floor),
            "l2_tp_ceiling": float(l2_ov["tp_ceiling"] if l2_ov.get("tp_ceiling") is not None else risk_prof.tp_ceiling),
            "l2_max_sl_atr": float(l2_ov["max_sl_atr"] if l2_ov.get("max_sl_atr") is not None else MAX_SL_ATR_L2),
            "l2_max_sl_chase_atr": float(l2_ov["max_sl_chase_atr"] if l2_ov.get("max_sl_chase_atr") is not None else MAX_SL_CHASE_ATR_L2),
            "l2_exclude_htf_swing": bool(self._l2_exclude_htf_swing),
            "us_session_max_sl_mult": float(US_SESSION_MAX_SL_MULT),
            "live_antitrap_shield": True,
            "live_news_blackout": True,
            "paper_antitrap_shield": False,
            "paper_news_blackout": False,
            "dead_rollover_utc": f"{DEAD_ROLLOVER_START_HOUR_UTC:02d}:00-{DEAD_ROLLOVER_END_HOUR_UTC:02d}:{DEAD_ROLLOVER_END_MINUTE_UTC:02d} UTC",
            "l1_execution_mode": "Paper Độc Lập" if self._uses_isolated_l1_paper() else ("Live MT5" if self._l1_live_mode else "Paper"),
            "l2_enabled": bool(self._is_l2_enabled()),
            "l2_execution_mode": "Paper Độc Lập" if self._uses_isolated_l2_paper() else ("Live MT5" if self._l2_live_mode else "Paper"),
            "l2_base_min_pool_score": float(plan_prof.base_min_pool_score),
            "l2_avoid_zone_min_score": float(plan_prof.avoid_zone_min_score),
            "l2_allow_counter_setup": bool(self._allows_l2_counter_setup()),
        }

        return AutoTradingStatus(
            mode=mode,
            symbol=self.symbol,
            bias=self._bias,
            setup_stage="idle" if self._setup is None else self._setup.stage,
            poi_status=poi_status,
            day_pnl=day_pnl,
            daily_loss_limit=loss_limit,
            entry_block_reason=reason,
            history_state=history_status.state,
            history_attempt=history_status.attempt,
            history_progress=history_status.progress,
            history_error=history_status.error,
            strategy_mode=self._strategy_mode,
            local_bias=self._local_bias,
            advisory_h4_bias=self._advisory_h1_bias or self._advisory_h4_bias,
            advisory_h1_bias=self._advisory_h1_bias or self._advisory_h4_bias,
            latest_gate=None if self._latest_gate is None else dict(self._latest_gate),
            cycle_snapshot=None,
            fills_per_hour=self._rolling_fill_count(),
            cycles_per_hour=0,
            funnel_counts=dict(self._funnel_counts),
            diagnostics=tuple(
                {key: value for key, value in item.items() if key != "key"}
                for item in self._diagnostics
            ),
            timeframe_preset=self._timeframe_preset,
            timeframe_preset_label=TIMEFRAME_PRESETS.get(
                self._timeframe_preset, TIMEFRAME_PRESETS.get("custom", {"label": "Tùy chỉnh (Custom)"})
            )["label"],
            trigger_tf=self._trigger_tf,
            setup_tf=self._setup_tf,
            macro_tf=self._macro_tf,
            available_timeframe_presets={
                k: v["label"] for k, v in TIMEFRAME_PRESETS.items()
            },
            available_timeframes=tuple(TIMEFRAMES.keys()),
            displacement_mult=self._displacement_mult,
            trigger_atr=trigger_atr,
            setup_atr=setup_atr,
            displacement_threshold=disp_thresh,
            sfp_status=self._latest_sfp_status,
            bypass_daily_loss=self._bypass_daily_loss,
            buffer_atr_mult=self._buffer_atr_mult,
            swing_left=self._swing_left,
            primary_rr=self._primary_rr,
            max_chase_atr=self._max_chase_atr,
            max_mss_body_atr=self._max_mss_body_atr,
            max_penetration_atr=self._max_penetration_atr,
            min_wick_body_ratio=self._min_wick_body_ratio,
            eqh_tolerance_atr=self._eqh_tolerance_atr,
            l2_enabled=self._is_l2_enabled(),
            l2_timeframe_preset=self._l2_timeframe_preset,
            l2_trigger_tf=self._l2_trigger_timeframe,
            l2_setup_tf=self._l2_setup_timeframe,
            l2_macro_tf=self._l2_macro_timeframe,
            l2_buffer_atr_mult=self._l2_buffer_atr_mult,
            l2_swing_left=self._l2_swing_left,
            l2_min_penetration_atr=self._l2_min_penetration_atr,
            l2_primary_rr=self._l2_primary_rr,
            l2_min_opposing_rr=self._l2_min_opposing_rr,
            l2_max_opposing_rr=self._l2_max_opposing_rr,
            l2_min_pool_score=self._l2_min_pool_score,
            l2_allow_counter_setup=self._l2_allow_counter_setup,
            l2_bias=self._l2_bias if self._uses_independent_l2_timeframes() else self._bias,
            l1_live_mode=bool(getattr(self, "_l1_live_mode", False)),
            l2_live_mode=bool(getattr(self, "_l2_live_mode", False)),
            enabled=bool(self._enabled),
            paused=bool(self._paused),
            l1_sl_min_dist=self._l1_sl_min_dist,
            l1_sl_max_dist=self._l1_sl_max_dist,
            l1_tp_floor=self._l1_tp_floor,
            l1_tp_ceiling=self._l1_tp_ceiling,
            l1_max_sl_atr=self._l1_max_sl_atr,
            l1_max_sl_chase_atr=self._l1_max_sl_chase_atr,
            l1_ob_only=self._l1_ob_only,
            l1_align_setup=self._l1_align_setup,
            l1_london_ny_only=self._l1_london_ny_only,
            l2_sl_min_dist=self._l2_sl_min_dist,
            l2_sl_max_dist=self._l2_sl_max_dist,
            l2_tp_floor=self._l2_tp_floor,
            l2_tp_ceiling=self._l2_tp_ceiling,
            l2_max_sl_atr=self._l2_max_sl_atr,
            l2_max_sl_chase_atr=self._l2_max_sl_chase_atr,
            l2_exclude_htf_swing=self._l2_exclude_htf_swing_override,
            trading_params=trading_params,
            l1_execution_mode=str(_l1_info["requested_mode"]),
            l1_effective_mode=str(_l1_info["effective_mode"]),
            l1_mode_reason=_l1_info["reason"],
            l2_execution_mode=str(_l2_info["requested_mode"]),
            l2_effective_mode=str(_l2_info["effective_mode"]),
            l2_mode_reason=_l2_info["reason"],
        )

    def set_bypass_daily_loss(self, bypass: bool, reset_capital: bool = True) -> AutoTradingStatus:
        self._bypass_daily_loss = bool(bypass)
        if hasattr(self.executor, "set_bypass_daily_loss"):
            self.executor.set_bypass_daily_loss(bypass=bypass, reset_capital=reset_capital)
        if bypass and reset_capital:
            self._baseline_equity = Decimal("500")
            self._baseline_date = datetime.now(timezone.utc).astimezone(HCM).date().isoformat()
        if bypass and self._entry_block_reason and "daily loss" in self._entry_block_reason.casefold():
            self._entry_block_reason = None
        self._persist_state()
        return self.status()

    def schedule_history_warmup(self, symbol: str) -> None:
        key = symbol.casefold()
        state = self._history_status.get(key)
        if self._history_ready and key == self.symbol.casefold():
            return
        existing = self._history_tasks.get(key)
        if existing is not None and not existing.done():
            return

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = self._history_loop
            if loop is None or loop.is_closed() or not loop.is_running():
                self._set_history_status(
                    symbol,
                    "unavailable",
                    progress="History warm-up could not be scheduled.",
                    error="No active application event loop is available.",
                )
                if key == self.symbol.casefold():
                    self._history_ready = False
                    self._history_error = "No active application event loop is available."
                return
            loop.call_soon_threadsafe(self._start_history_warmup, symbol, loop)
            return

        self._history_loop = loop
        if state is None or state.state != "ready":
            self._set_history_status(
                symbol,
                "checking",
                attempt=0,
                progress="Checking saved tick history.",
            )
        self._start_history_warmup(symbol, loop)

    def _start_history_warmup(
        self, symbol: str, loop: asyncio.AbstractEventLoop
    ) -> None:
        key = symbol.casefold()
        existing = self._history_tasks.get(key)
        if existing is not None and not existing.done():
            return
        task = loop.create_task(self._warmup_history(symbol))
        self._history_tasks[key] = task

    async def _warmup_history(self, symbol: str) -> None:
        key = symbol.casefold()
        if key == self.symbol.casefold():
            self._history_ready = False
        try:
            await asyncio.to_thread(self._sync_rates_from_mt5_or_store, symbol)

            ticks = await self._read_symbol_history(symbol)
            if not self._is_current_warmup_symbol(key):
                return
            self._install_symbol_history(ticks)
            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            self._warm_up_closed_frames(now_msc)
            try:
                self._verify_warmup_history()
            except RuntimeError as exc:
                deficits = str(exc)
            else:
                self._finish_history_warmup(
                    symbol,
                    "ready",
                    progress="OHLCV rates synced; all required closed bars are ready.",
                )
                return

            max_days = max(1, int(self.settings.snapshot_days))
            lookback_days = min(5, max_days)
            attempt = self._history_status.get(
                key, _HistoryWarmupStatus("checking")
            ).attempt
            last_error = deficits
            tick_store = ParquetTickStore(self.settings.parquet_dir)
            while True:
                if self._is_current_warmup_symbol(key):
                    self._set_history_status(
                        symbol,
                        "backfilling",
                        attempt=attempt,
                        progress=(
                            f"Fetching up to {lookback_days} days of tick history; "
                            f"{deficits}."
                        ),
                        error=last_error,
                    )

                end_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
                start_msc = end_msc - lookback_days * 24 * 60 * 60 * 1000
                ticks: list[dict[str, object]] | None = None
                for retry in range(4):
                    attempt += 1
                    if self._is_current_warmup_symbol(key):
                        self._set_history_status(
                            symbol,
                            "backfilling",
                            attempt=attempt,
                            progress=(
                                f"Backfill attempt {retry + 1}/4 for "
                                f"{lookback_days}-day history."
                            ),
                            error=last_error,
                        )
                    try:
                        fetch = getattr(self.market_data, "fetch_history_range")
                        ticks = await fetch(symbol, start_msc, end_msc)
                        if not ticks:
                            raise HistoryUnavailableError(
                                f"MT5 returned no ticks for {symbol} in the requested range."
                            )
                        break
                    except Exception as exc:
                        last_error = str(exc)
                        if retry < 3:
                            await asyncio.sleep(min(0.25 * (2**retry), 2.0))

                if ticks is None:
                    self._finish_history_warmup(
                        symbol,
                        "unavailable",
                        progress="MT5 history fetch failed after four attempts.",
                        error=last_error,
                        attempt=attempt,
                    )
                    return

                rows = [
                    {**tick, "symbol": symbol}
                    for tick in ticks
                    if start_msc <= int(tick["time_msc"]) <= end_msc
                ]
                if rows:
                    compacted = downsample_per_second_extremes(rows)
                    await asyncio.to_thread(tick_store.append_ticks_sync, compacted)

                if not self._is_current_warmup_symbol(key):
                    return
                updated_ticks = await self._read_symbol_history(symbol)
                if not self._is_current_warmup_symbol(key):
                    return
                self._install_symbol_history(updated_ticks)
                self._warm_up_closed_frames(end_msc)
                try:
                    self._verify_warmup_history()
                except RuntimeError as exc:
                    deficits = str(exc)
                else:
                    self._finish_history_warmup(
                        symbol,
                        "ready",
                        progress="Tick backfill completed; required closed bars are ready.",
                        attempt=attempt,
                    )
                    return

                if lookback_days >= max_days:
                    self._finish_history_warmup(
                        symbol,
                        "unavailable",
                        progress=(
                            f"History remains incomplete at the configured "
                            f"{max_days}-day snapshot limit."
                        ),
                        error=(
                            f"{deficits} (snapshot history limit: {max_days} days)"
                        ),
                        attempt=attempt,
                    )
                    return
                lookback_days = min(lookback_days + 5, max_days)
        except Exception as exc:
            self._finish_history_warmup(
                symbol,
                "unavailable",
                progress="History warm-up failed.",
                error=str(exc),
                attempt=self._history_status.get(
                    key, _HistoryWarmupStatus("checking")
                ).attempt,
            )

    async def _read_symbol_history(self, symbol: str) -> pd.DataFrame:
        tick_store = ParquetTickStore(self.settings.parquet_dir)
        return await asyncio.to_thread(
            tick_store.load_recent_sync,
            symbol,
            hours=min(168, max(48, int(self.settings.snapshot_days * 24))),
        )

    def _install_symbol_history(self, ticks: pd.DataFrame) -> None:
        self._ticks = pd.DataFrame()
        if not self._rates_synced:
            self._frames = {}
        self._last_resample_time_msc = None
        self._last_closed_at.clear()
        if ticks is not None and not ticks.empty:
            if len(ticks) > 300_000:
                ticks = ticks.tail(300_000).reset_index(drop=True)
            self._ticks = ticks.copy()
            self._last_resample_time_msc = int(self._ticks["time_msc"].max())
        self._refresh_frames()

    def _is_current_warmup_symbol(self, key: str) -> bool:
        return key == self.symbol.casefold()

    def _finish_history_warmup(
        self,
        symbol: str,
        state: Literal["ready", "unavailable"],
        *,
        progress: str,
        error: str | None = None,
        attempt: int | None = None,
    ) -> None:
        self._set_history_status(
            symbol,
            state,
            progress=progress,
            error=error,
            attempt=attempt,
        )
        if not self._is_current_warmup_symbol(symbol.casefold()):
            return
        self._history_ready = state == "ready"
        self._history_error = None if state == "ready" else f"Tick history unavailable: {error}"

    def _set_history_status(
        self,
        symbol: str,
        state: Literal["checking", "backfilling", "ready", "unavailable"],
        *,
        attempt: int | None = None,
        progress: str | None = None,
        error: str | None = None,
    ) -> None:
        key = symbol.casefold()
        previous = self._history_status.get(key, _HistoryWarmupStatus(state))
        self._history_status[key] = _HistoryWarmupStatus(
            state=state,
            attempt=previous.attempt if attempt is None else attempt,
            progress=progress,
            error=error,
        )

    def _current_history_status(self) -> _HistoryWarmupStatus:
        state = self._history_status.get(self.symbol.casefold())
        if state is not None:
            return state
        return _HistoryWarmupStatus(
            state="ready" if self._history_ready else "checking",
            progress="Checking saved tick history.",
            error=self._history_error,
        )

    def _append_tick(self, quote: Quote) -> None:
        self._tick_buffer.append(
            {
                "time_msc": int(quote.time_msc),
                "symbol": quote.symbol,
                "bid": float(quote.bid),
                "ask": float(quote.ask),
                "last": 0.0,
                "volume": 0.0,
                "volume_real": 0.0,
            }
        )
        if len(self._tick_buffer) >= 200:
            self._flush_tick_buffer()

    def _flush_tick_buffer(self) -> None:
        if not self._tick_buffer:
            return
        new_df = pd.DataFrame(self._tick_buffer)
        self._tick_buffer.clear()
        new_df["datetime"] = pd.to_datetime(new_df["time_msc"], unit="ms", utc=True)
        if self._ticks.empty:
            self._ticks = new_df
        else:
            self._ticks = pd.concat([self._ticks, new_df], ignore_index=True)
        if len(self._ticks) > 100_000:
            self._ticks = self._ticks.tail(100_000).reset_index(drop=True)

    @property
    def _active_timeframes(self) -> set[str]:
        base = {
            self._trigger_tf,
            self._setup_tf,
            self._macro_tf,
            self._l2_trigger_tf,
            self._l2_setup_tf,
            self._l2_macro_tf,
            "1h",
            "4h",
        }
        if self._experimental_flows is not None:
            try:
                base |= set(self._experimental_flows.required_timeframes(self.symbol))
            except Exception:
                pass
        return base

    def _healing_timeframes(self) -> set[str]:
        tfs = set(self._active_timeframes) | {"1min", "15min"}
        try:
            tfs |= set(get_plan_profile(self.symbol).required_tf_counts().keys())
        except Exception:
            pass
        return {tf for tf in tfs if tf in TIMEFRAMES}

    @staticmethod
    def _compute_delta_fetch_count(tf: str, frame: pd.DataFrame | None, now_utc: pd.Timestamp) -> tuple[bool, int]:
        tf_delta = TIMEFRAMES.get(tf, pd.Timedelta(hours=1))
        tf_sec = max(60.0, float(tf_delta.total_seconds()))
        if frame is not None and not frame.empty and "datetime" in frame.columns:
            try:
                last_bar_utc = pd.to_datetime(frame["datetime"].iloc[-1], utc=True)
                gap_sec = max(0.0, float((now_utc - last_bar_utc).total_seconds()))
                if len(frame) >= 50 and gap_sec <= tf_sec * 1.5:
                    return True, 0
                missing_bars = int(math.ceil(gap_sec / tf_sec)) + 15
                min_seed = 50 if len(frame) >= 50 else (2500 if tf == "15min" else 200)
                return False, max(200, min_seed, min(10_000, missing_bars))
            except Exception:
                pass
        if tf == "15min":
            return False, 2500
        if tf_sec <= 900.0:
            return False, 500
        return False, 300

    def _sync_rates_from_mt5_or_store(self, symbol: str, *, include_auxiliary: bool = False) -> bool:
        active = self._active_timeframes
        targets = self._healing_timeframes() if include_auxiliary else active
        ohlcv_store = ParquetOHLCVStore(self.settings.ohlcv_dir)
        fetch_sync = getattr(self.market_data, "fetch_rates_sync", None)
        now_utc = pd.Timestamp.now(tz="UTC")
        synced_active = 0

        for tf in targets:
            frame = pd.DataFrame()
            try:
                frame = ohlcv_store.load_frame(tf, symbol)
            except Exception:
                frame = pd.DataFrame()

            is_fresh_cache, fetch_count = self._compute_delta_fetch_count(tf, frame, now_utc)
            if is_fresh_cache:
                if tf in active:
                    self._frames[tf] = frame.tail(300).reset_index(drop=True)
                    synced_active += 1
                continue

            if callable(fetch_sync) and fetch_count > 0:
                try:
                    fetched = fetch_sync(symbol, tf, count=fetch_count)
                    if isinstance(fetched, pd.DataFrame) and not fetched.empty:
                        ohlcv_store.merge_frame(tf, symbol, fetched)
                        frame = ohlcv_store.load_frame(tf, symbol)
                except Exception as exc:
                    logger.debug("Không thể fetch rates %s cho %s từ MT5: %s", tf, symbol, exc)

            if frame is not None and not frame.empty and tf in active:
                self._frames[tf] = frame.tail(300).reset_index(drop=True)
                synced_active += 1

        self._rates_synced = (synced_active == len(active))
        return self._rates_synced

    def heal_ohlcv_and_warmup(self) -> bool:
        ok = self._sync_rates_from_mt5_or_store(self.symbol, include_auxiliary=True)
        now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
        self._warm_up_closed_frames(now_msc)
        try:
            self._verify_warmup_history()
        except Exception:
            pass
        return ok

    @staticmethod
    def _merge_ohlc_frames(existing: pd.DataFrame, incoming: pd.DataFrame, *, incoming_authoritative: bool = False) -> pd.DataFrame:
        ex = existing.copy()
        inc = incoming.copy()
        ex["datetime"] = pd.to_datetime(ex["datetime"], utc=True)
        inc["datetime"] = pd.to_datetime(inc["datetime"], utc=True)
        if incoming_authoritative:
            combined = pd.concat([ex, inc], ignore_index=True)
            combined = combined.drop_duplicates(subset=["datetime"], keep="last")
            return combined.sort_values("datetime").tail(300).reset_index(drop=True)
        combined = pd.concat([ex, inc], ignore_index=True).sort_values("datetime", kind="mergesort")
        agg_map: dict[str, str] = {"open": "first", "high": "max", "low": "min", "close": "last"}
        for col in combined.columns:
            if col not in agg_map and col != "datetime":
                agg_map[col] = "last"
        merged = combined.groupby("datetime", as_index=False, sort=True).agg(agg_map)
        return merged.tail(300).reset_index(drop=True)

    def _crossed_timeframes(self, now_msc: int) -> set[str]:
        if self._last_resample_time_msc is None:
            return set()
        last = self._last_resample_time_msc
        return {
            duration
            for duration in self._active_timeframes
            if duration in TIMEFRAMES
            and (last // int(TIMEFRAMES[duration].total_seconds() * 1000))
            != (now_msc // int(TIMEFRAMES[duration].total_seconds() * 1000))
        }

    def _refresh_frames(self, crossed_tfs: set[str] | None = None) -> None:
        self._flush_tick_buffer()
        active = self._active_timeframes
        heal_mono = getattr(self, "_cold_tf_heal_attempt_mono", None)
        if heal_mono is None:
            heal_mono = {}
            self._cold_tf_heal_attempt_mono = heal_mono
        prev_active = getattr(self, "_prev_active_timeframes", None)
        if prev_active is None:
            prev_active = set()
        for removed_tf in list(heal_mono.keys()):
            if removed_tf not in active:
                heal_mono.pop(removed_tf, None)
        for added_tf in (active - prev_active):
            heal_mono.pop(added_tf, None)
        self._prev_active_timeframes = set(active)

        synced_from_mt5: set[str] = set()
        tfs_to_sync: set[str] = set()
        now_mono = _time.monotonic()
        if crossed_tfs is not None:
            crossed_active = set(crossed_tfs) & active
            cold_heals = {
                tf
                for tf in active
                if tf not in crossed_active
                and (self._frames.get(tf) is None or len(self._frames[tf]) < 60)
                and (now_mono - heal_mono.get(tf, -1e9)) >= 30.0
            }
            tfs_to_sync = crossed_active | cold_heals
        if tfs_to_sync and getattr(self.market_data, "connected", None) is True:
            fetch_sync = getattr(self.market_data, "fetch_rates_sync", None)
            if callable(fetch_sync):
                ohlcv_store = ParquetOHLCVStore(self.settings.ohlcv_dir)
                now_utc = (
                    pd.to_datetime(self._last_quote.time_msc, unit="ms", utc=True)
                    if self._last_quote is not None
                    else pd.Timestamp(datetime.now(timezone.utc))
                )
                for tf in tfs_to_sync:
                    if tf not in active:
                        continue
                    heal_mono[tf] = now_mono
                    try:
                        existing_tf = self._frames.get(tf)
                        if existing_tf is None or existing_tf.empty or "datetime" not in existing_tf.columns:
                            stored_tf = ohlcv_store.load_frame(tf, self.symbol)
                            if stored_tf is not None and not stored_tf.empty and "datetime" in stored_tf.columns:
                                s_clean = stored_tf.copy()
                                s_clean["datetime"] = pd.to_datetime(s_clean["datetime"], utc=True)
                                existing_tf = s_clean.sort_values("datetime").tail(300).reset_index(drop=True)
                                self._frames[tf] = existing_tf
                        is_fresh, delta_cnt = self._compute_delta_fetch_count(tf, existing_tf, now_utc)
                        has_warmup = existing_tf is not None and len(existing_tf) >= 60
                        fetch_cnt = 6 if (is_fresh and has_warmup) else max(6, delta_cnt)
                        fetched = fetch_sync(self.symbol, tf, count=fetch_cnt)
                        if isinstance(fetched, pd.DataFrame) and not fetched.empty and "datetime" in fetched.columns:
                            if existing_tf is not None and not existing_tf.empty and "datetime" in existing_tf.columns:
                                self._frames[tf] = self._merge_ohlc_frames(
                                    existing_tf, fetched, incoming_authoritative=True
                                )
                            else:
                                f_clean = fetched.copy()
                                f_clean["datetime"] = pd.to_datetime(f_clean["datetime"], utc=True)
                                self._frames[tf] = f_clean.sort_values("datetime").tail(300).reset_index(drop=True)
                            ohlcv_store.merge_frame(tf, self.symbol, fetched)
                            synced_from_mt5.add(tf)
                    except Exception as exc:
                        logger.debug("[%s] Không thể làm mới nến đóng %s từ MT5: %s", self.symbol, tf, exc)

        if self._ticks.empty:
            return
        recent_ticks = self._ticks.tail(20_000) if len(self._ticks) > 20_000 else self._ticks
        for timeframe in active:
            if timeframe in synced_from_mt5:
                continue
            existing = self._frames.get(timeframe)
            if (
                crossed_tfs is not None
                and timeframe not in crossed_tfs
                and existing is not None
                and not existing.empty
            ):
                continue
            resampled = resample_ticks(recent_ticks, timeframe)
            if resampled.empty:
                continue
            if self._rates_synced and existing is not None and not existing.empty and "datetime" in existing.columns and "datetime" in resampled.columns:
                self._frames[timeframe] = self._merge_ohlc_frames(
                    existing, resampled, incoming_authoritative=False
                )
            else:
                self._frames[timeframe] = resampled.tail(300).reset_index(drop=True)

    def _should_refresh_frames(self, now_msc: int) -> bool:
        if self._last_resample_time_msc is None:
            return True
        last = self._last_resample_time_msc
        active = self._active_timeframes
        return any(
            last // int(TIMEFRAMES[duration].total_seconds() * 1000)
            != now_msc // int(TIMEFRAMES[duration].total_seconds() * 1000)
            for duration in active
            if duration in TIMEFRAMES
        )

    def _load_symbol_history(self, symbol: str) -> None:
        self._frames = {}
        self._last_resample_time_msc = None
        self._sync_rates_from_mt5_or_store(symbol)

        ticks = ParquetTickStore(self.settings.parquet_dir).load_recent_sync(
            symbol,
            hours=min(168, max(48, int(self.settings.snapshot_days * 24))),
        )
        self._ticks = pd.DataFrame()
        if ticks is not None and not ticks.empty:
            if len(ticks) > 300_000:
                ticks = ticks.tail(300_000).reset_index(drop=True)
            self._ticks = ticks.copy()
            self._last_resample_time_msc = int(self._ticks["time_msc"].max())
        self._refresh_frames()

    def _verify_warmup_history(self) -> None:
        macro_tf = self._macro_tf
        required_bars = {
            self._trigger_tf: _TIMEFRAME_MIN_CLEAN.get(self._trigger_tf, 10),
            self._setup_tf: _TIMEFRAME_MIN_CLEAN.get(self._setup_tf, 5),
            macro_tf: _TIMEFRAME_MIN_CLEAN.get(macro_tf, 5),
        }
        deficits = [
            f"{timeframe} requires {required} closed bars, found "
            f"{len(self._frames.get(timeframe, pd.DataFrame()))}"
            for timeframe, required in required_bars.items()
            if len(self._frames.get(timeframe, pd.DataFrame())) < required
        ]
        if deficits:
            raise RuntimeError("required warm-up history is incomplete: " + "; ".join(deficits))
        self._history_ready = True
        self._history_error = None

    def _determine_macro_bias(
        self,
        frame: pd.DataFrame,
        timeframe: str,
        swing_left: int | None = None,
    ) -> Bias | None:
        if frame.empty:
            return None
        left_val = self._swing_left if swing_left is None else int(swing_left)
        return determine_structure_bias(frame.tail(80).reset_index(drop=True), left=left_val)

    def _determine_local_bias(self, frame: pd.DataFrame, swing_left: int | None = None) -> Bias | None:
        if frame.empty:
            return None
        left_val = self._swing_left if swing_left is None else int(swing_left)
        return determine_structure_bias(frame.tail(80).reset_index(drop=True), left=left_val)

    def _warm_up_closed_frames(self, now_msc: int) -> None:
        if not self._frames:
            return
        raw_closed = {
            timeframe: self._closed_frame(timeframe, now_msc)
            for timeframe in TIMEFRAMES
        }
        macro_tf = self._macro_tf
        trigger_tf = self._trigger_tf
        setup_tf = self._setup_tf
        l2_macro_tf = self._l2_macro_tf or macro_tf
        quality_tfs_set: list[str] = []
        for tf in (trigger_tf, setup_tf, macro_tf, self._l2_trigger_tf, self._l2_setup_tf, l2_macro_tf):
            if tf in raw_closed and tf not in quality_tfs_set:
                quality_tfs_set.append(tf)
        quality = {
            timeframe: filter_strategy_bars(raw_closed[timeframe], timeframe)
            for timeframe in quality_tfs_set
        }
        self._quality_results = quality
        for timeframe, result in quality.items():
            for flagged in result.flagged_timestamps:
                self._record_diagnostic(
                    "decision_transition",
                    pd.Timestamp(flagged),
                    {"gate": "outlier", "timeframe": timeframe},
                    key=("outlier", timeframe, pd.Timestamp(flagged).isoformat()),
                )
        for timeframe, frame in raw_closed.items():
            self._frames[timeframe] = (
                quality[timeframe].frame if timeframe in quality else frame
            )
            if not self._frames[timeframe].empty:
                self._mark_latest(timeframe, self._frames[timeframe])

        macro_frame = self._frames.get(macro_tf, pd.DataFrame())
        frame_setup = self._frames.get(setup_tf, pd.DataFrame())
        frame_trigger = self._frames.get(trigger_tf, pd.DataFrame())
        macro_bias = (
            self._determine_macro_bias(macro_frame, macro_tf)
            if not macro_frame.empty
            else None
        )
        self._advisory_h1_bias = macro_bias
        self._advisory_h4_bias = macro_bias
        self._bias = macro_bias
        self._local_bias = self._determine_local_bias(frame_setup) if not frame_setup.empty else None
        if self._bias is None and (self._setup is not None or self._setup_stack):
            self._setup = None
            self._setup_stack.clear()

        if self._uses_independent_l2_timeframes():
            l2_macro_frame = self._frames.get(l2_macro_tf, pd.DataFrame())
            l2_setup_frame = self._frames.get(self._l2_setup_tf, pd.DataFrame())
            l2_trig_frame = self._frames.get(self._l2_trigger_tf, pd.DataFrame())
            self._l2_macro_bias = (
                self._determine_macro_bias(l2_macro_frame, l2_macro_tf, swing_left=self._l2_swing_left)
                if not l2_macro_frame.empty
                else None
            )
            self._l2_local_bias = (
                self._determine_local_bias(l2_setup_frame, swing_left=self._l2_swing_left)
                if not l2_setup_frame.empty
                else None
            )
            self._l2_bias = self._l2_macro_bias
            if not l2_trig_frame.empty:
                self._l2_last_trigger_at = pd.Timestamp(l2_trig_frame.iloc[-1]["datetime"])
        else:
            self._l2_macro_bias = macro_bias
            self._l2_local_bias = self._local_bias
            self._l2_bias = self._bias
            if not frame_trigger.empty:
                self._l2_last_trigger_at = pd.Timestamp(frame_trigger.iloc[-1]["datetime"])

        if self._experimental_flows is not None and hasattr(self._experimental_flows, "warm_up"):
            try:
                exp_closed = {
                    tf: self._frames.get(tf, pd.DataFrame())
                    for tf in self._experimental_flows.required_timeframes(self.symbol)
                }
                self._experimental_flows.warm_up(self.symbol, {**self._frames, **exp_closed})
            except Exception as exc:
                logger.debug("[%s] experimental_flows warm_up error: %s", self.symbol, exc)

        if not all(result.ready for result in quality.values()):
            return
        if not frame_setup.empty:
            if self._setup is not None:
                invalidated = (
                    self._setup.zone.side != self._bias
                    or (
                        self._setup.zone.side == "buy"
                        and float(frame_setup.iloc[-1]["close"]) < self._setup.zone.lower
                    )
                    or (
                        self._setup.zone.side == "sell"
                        and float(frame_setup.iloc[-1]["close"]) > self._setup.zone.upper
                    )
                )
                if invalidated:
                    self._setup = None
                    self._persist_state()
            self._advance_setup(frame_setup)
            if self._setup is not None and self._setup.stage == "candidate":
                self._maybe_promote_3m_retest(frame_trigger)

    def _closed_frame(self, timeframe: str, now_msc: int) -> pd.DataFrame:
        frame = self._frames.get(timeframe, pd.DataFrame())
        if frame.empty or "datetime" not in frame:
            return frame.iloc[0:0].copy()
        now = pd.to_datetime(now_msc, unit="ms", utc=True)
        duration = TIMEFRAMES[timeframe]
        starts = pd.to_datetime(frame["datetime"], utc=True, errors="coerce")
        return frame.loc[starts + duration <= now].copy().reset_index(drop=True)

    def _process_closed_frames(self, quote: Quote) -> None:
        exp_tfs: set[str] = set()
        if self._experimental_flows is not None:
            try:
                exp_tfs = set(self._experimental_flows.required_timeframes(self.symbol))
            except Exception:
                exp_tfs = set()
        needed_tfs = {
            tf for tf in (
                self._trigger_tf,
                self._setup_tf,
                self._macro_tf,
                self._l2_trigger_tf,
                self._l2_setup_tf,
                self._l2_macro_tf,
                "1h",
                "4h",
                *exp_tfs,
            )
            if tf in TIMEFRAMES
        }
        raw_closed = {
            timeframe: self._closed_frame(timeframe, quote.time_msc)
            for timeframe in needed_tfs
        }
        macro_tf = self._macro_tf
        l2_macro_tf = self._l2_macro_tf or macro_tf
        quality_timeframes: list[str] = []
        for tf in (self._trigger_tf, self._setup_tf, macro_tf, self._l2_trigger_tf, self._l2_setup_tf, l2_macro_tf, *sorted(exp_tfs)):
            if tf in raw_closed and tf not in quality_timeframes:
                quality_timeframes.append(tf)
        quality = {
            timeframe: filter_strategy_bars(raw_closed[timeframe], timeframe)
            for timeframe in quality_timeframes
        }
        self._quality_results = quality
        closed = {**raw_closed, **{key: result.frame for key, result in quality.items()}}
        for timeframe, frame in closed.items():
            self._frames[timeframe] = frame

        if self._experimental_flows is not None:
            try:
                self._experimental_flows.on_quote(quote, closed)
            except Exception as exc:
                logger.debug("[%s] experimental_flows on_quote error: %s", self.symbol, exc)

        raw_latest = {
            timeframe: (
                pd.Timestamp(frame.iloc[-1]["datetime"])
                if not frame.empty else None
            )
            for timeframe, frame in raw_closed.items()
        }
        for timeframe, result in quality.items():
            for flagged in result.flagged_timestamps:
                self._record_diagnostic(
                    "decision_transition",
                    pd.Timestamp(flagged),
                    {"gate": "outlier", "timeframe": timeframe},
                    key=("outlier", timeframe, pd.Timestamp(flagged).isoformat()),
                )

        l2_tfs = {self._l2_trigger_tf, self._l2_setup_tf, l2_macro_tf}
        l2_ready = all(quality[tf].ready for tf in l2_tfs if tf in quality) and not any(
            raw_latest.get(tf) is not None and raw_latest.get(tf) in quality[tf].flagged_timestamps
            for tf in l2_tfs if tf in quality
        )
        if self._uses_independent_l2_timeframes() and l2_ready and not self._flow_delegated_to_unified(2):
            l2_macro_frame = closed.get(l2_macro_tf, pd.DataFrame())
            l2_setup_frame = closed.get(self._l2_setup_tf, pd.DataFrame())
            l2_trig_frame = closed.get(self._l2_trigger_tf, pd.DataFrame())
            if not l2_macro_frame.empty:
                self._l2_macro_bias = self._determine_macro_bias(l2_macro_frame, l2_macro_tf, swing_left=self._l2_swing_left)
            else:
                self._l2_macro_bias = None
            if not l2_setup_frame.empty:
                self._l2_local_bias = self._determine_local_bias(l2_setup_frame, swing_left=self._l2_swing_left)
            self._l2_bias = self._l2_macro_bias
            if not l2_trig_frame.empty:
                l2_starts = pd.to_datetime(l2_trig_frame["datetime"], utc=True, errors="coerce")
                l2_prev = self._l2_last_trigger_at
                l2_new_indexes = [
                    idx for idx, ts in l2_starts.items()
                    if l2_prev is None or ts > l2_prev
                ]
                for idx in l2_new_indexes:
                    self._try_l2_independent_entry(
                        quote,
                        l2_trig_frame.iloc[: idx + 1],
                        l2_setup_frame,
                        l2_macro_frame,
                    )
                    self._l2_last_trigger_at = pd.Timestamp(l2_trig_frame.iloc[idx]["datetime"])

        l1_tfs = {self._trigger_tf, self._setup_tf, macro_tf}
        l1_quality = {tf: quality[tf] for tf in l1_tfs if tf in quality}
        new_bar = (
            raw_latest.get(self._trigger_tf) is not None
            and self._last_closed_at.get(self._trigger_tf) != raw_latest.get(self._trigger_tf)
        )
        latest_trigger = raw_latest.get(self._trigger_tf)
        if not all(result.ready for result in l1_quality.values()):
            if new_bar:
                reasons = [
                    f"{timeframe}: {result.reason}"
                    for timeframe, result in l1_quality.items()
                    if not result.ready
                ]
                latest_is_outlier = any(
                    raw_latest.get(timeframe) is not None
                    and raw_latest.get(timeframe) in result.flagged_timestamps
                    for timeframe, result in l1_quality.items()
                )
                self._record_gate(
                    "outlier" if latest_is_outlier else "data_quality",
                    (
                        "The latest closed strategy bar is a discontinuity and was excluded."
                        if latest_is_outlier else "; ".join(reasons)
                    ),
                    latest_trigger,
                    {
                        "readiness": {key: result.ready for key, result in l1_quality.items()},
                        "clean_bars": {key: len(result.frame) for key, result in l1_quality.items()},
                        "flagged_bars": {
                            key: [stamp.isoformat() for stamp in result.flagged_timestamps]
                            for key, result in l1_quality.items()
                        },
                    },
                )
                self._funnel_counts["closed_bar_decisions"] += 1
                if latest_trigger is not None:
                    self._last_closed_at[self._trigger_tf] = latest_trigger
            return

        latest_flagged = any(
            raw_latest.get(timeframe) is not None
            and raw_latest.get(timeframe) in result.flagged_timestamps
            for timeframe, result in l1_quality.items()
        )
        if latest_flagged:
            if new_bar:
                self._funnel_counts["closed_bar_decisions"] += 1
                self._record_gate(
                    "outlier",
                    "The latest closed strategy bar is a discontinuity and was excluded.",
                    latest_trigger,
                    {
                        "flagged_timestamps": [
                            stamp.isoformat()
                            for result in quality.values()
                            for stamp in result.flagged_timestamps
                        ],
                        "measurements": {
                            timeframe: {"clean_bars": len(result.frame), "ready": result.ready}
                            for timeframe, result in quality.items()
                        },
                    },
                )
                if latest_trigger is not None:
                    self._last_closed_at[self._trigger_tf] = latest_trigger
            return

        macro_frame = closed.get(macro_tf, pd.DataFrame())
        if self._has_new_closed_bar(macro_tf, macro_frame) or (self._bias is None and not macro_frame.empty):
            new_macro_bias = self._determine_macro_bias(macro_frame, macro_tf)
            self._advisory_h1_bias = new_macro_bias
            self._advisory_h4_bias = new_macro_bias
            if new_macro_bias != self._bias:
                self._bias = new_macro_bias
                self._setup = None
                self._setup_stack.clear()
                self._persist_state()
            self._mark_latest(macro_tf, macro_frame)

        frame9 = closed.get(self._setup_tf, pd.DataFrame())
        if self._has_new_closed_bar(self._setup_tf, frame9):
            previous = self._last_closed_at.get(self._setup_tf)
            starts = pd.to_datetime(frame9["datetime"], utc=True, errors="coerce")
            new_indexes = [
                index for index, timestamp in starts.items()
                if previous is None or timestamp > previous
            ]
            for index in new_indexes:
                prefix = frame9.iloc[: index + 1]
                self._local_bias = self._determine_local_bias(prefix)
                if self._advisory_h1_bias != self._bias:
                    self._bias = self._advisory_h1_bias
                    self._setup = None
                    self._setup_stack.clear()
                    self._persist_state()
                self._advance_setup(prefix)
            self._mark_latest(self._setup_tf, frame9)

        frame3 = closed.get(self._trigger_tf, pd.DataFrame())
        if self._has_new_closed_bar(self._trigger_tf, frame3):
            previous = self._last_closed_at.get(self._trigger_tf)
            starts = pd.to_datetime(frame3["datetime"], utc=True, errors="coerce")
            new_indexes = [
                index for index, timestamp in starts.items()
                if previous is None or timestamp > previous
            ]
            for index in new_indexes:
                self._funnel_counts["closed_bar_decisions"] += 1
                self._try_mss_entry(
                    quote,
                    frame3.iloc[: index + 1],
                    frame9,
                    macro_frame,
                )
            self._mark_latest(self._trigger_tf, frame3)

    def _maybe_promote_3m_retest(self, frame3: pd.DataFrame) -> None:
        if frame3.empty:
            return
        last3 = frame3.iloc[-1]
        last3_time = pd.Timestamp(last3["datetime"])
        last_setup_time = self._last_closed_at.get(self._setup_tf)
        if last_setup_time is not None and last3_time < last_setup_time + TIMEFRAMES[self._setup_tf]:
            return

        if self._setup_stack:
            surviving: list[_PendingSetup] = []
            promoted = False
            removed = False
            c_last = float(last3["close"])
            l_last = float(last3["low"])
            h_last = float(last3["high"])
            trig_inv_enabled = self._requires_l1_trigger_invalidation()
            trig_a = float(atr(frame3, period=14).iloc[-1]) if len(frame3) >= 14 else 0.0
            tol_inv = L1_RETEST_BREATHING_ATR * trig_a if (math.isfinite(trig_a) and trig_a > 0) else 0.0
            for item in self._setup_stack:
                z = item.zone
                if last3_time > pd.Timestamp(z.formed_at):
                    invalidated = trig_inv_enabled and (
                        (z.side == "buy" and c_last < z.lower - tol_inv)
                        or (z.side == "sell" and c_last > z.upper + tol_inv)
                    )
                    if invalidated:
                        removed = True
                        continue
                    if item.stage == "candidate" and l_last <= z.upper and h_last >= z.lower:
                        item.stage = "retest"
                        item.retest_at = last3_time
                        promoted = True
                surviving.append(item)
            self._setup_stack = surviving
            self._sync_primary_setup()
            if promoted or removed:
                self._persist_state()
            return

        if self._setup is None or self._setup.stage != "candidate":
            return
        zone = self._setup.zone
        if last3_time <= pd.Timestamp(zone.formed_at):
            return
        invalidated = self._requires_l1_trigger_invalidation() and (
            (zone.side == "buy" and float(last3["close"]) < zone.lower)
            or (zone.side == "sell" and float(last3["close"]) > zone.upper)
        )
        if invalidated:
            return
        intersects = (
            float(last3["low"]) <= zone.upper
            and float(last3["high"]) >= zone.lower
        )
        if intersects:
            self._setup.stage = "retest"
            self._setup.retest_at = last3_time
            self._persist_state()

    def _record_gate(
        self,
        gate: str,
        reason: str,
        timestamp: pd.Timestamp | None,
        measurements: dict[str, object],
    ) -> None:
        at = None if timestamp is None else pd.Timestamp(timestamp).isoformat()
        self._latest_gate = {
            "gate": gate,
            "reason": reason,
            "timestamp": at,
            "measurements": measurements,
        }
        self._funnel_counts.setdefault(gate, 0)
        self._funnel_counts[gate] += 1
        signature = (gate, reason)
        if signature != self._last_gate_signature:
            self._record_diagnostic(
                "decision_transition",
                timestamp,
                {"gate": gate, "reason": reason, **measurements},
                key=("gate", *signature),
            )
            self._last_gate_signature = signature

    def _record_diagnostic(
        self,
        event: str,
        timestamp: pd.Timestamp | None,
        measurements: dict[str, object],
        *,
        key: tuple[object, ...],
    ) -> None:
        if (
            event == "decision_transition"
            and key
            and key[0] == "outlier"
            and any(item.get("key") == key for item in self._diagnostics)
        ):
            return
        self._diagnostics.append({
            "event": event,
            "symbol": self.symbol,
            "timestamp": None if timestamp is None else pd.Timestamp(timestamp).isoformat(),
            "measurements": measurements,
            "key": key,
        })
        if len(self._diagnostics) > 200:
            del self._diagnostics[:-200]

    def _advance_setup(self, frame9: pd.DataFrame) -> None:
        if frame9.empty:
            return
        if self._is_forex_l2_only_symbol() or not self._is_l1_profile_enabled() or self._flow_delegated_to_unified(1):
            if self._setup is not None or self._setup_stack:
                self._setup = None
                self._setup_stack.clear()
                self._persist_state()
            return
        last = frame9.iloc[-1]
        last_time = pd.Timestamp(last["datetime"])
        if self._bias is None:
            if self._setup is not None or self._setup_stack:
                self._setup = None
                self._setup_stack.clear()
                self._persist_state()
            self._record_gate(
                "local_bias",
                f"SMC requires a confirmed {self._macro_tf} macro structure bias.",
                last_time,
                {"macro_bias": self._advisory_h1_bias, "local_bias": self._local_bias, "clean_bars": len(frame9)},
            )
            return

        if not self._setup_stack and self._setup is not None:
            self._setup_stack = [self._setup]

        c_last = float(last["close"])
        l_last = float(last["low"])
        h_last = float(last["high"])
        is_counter_local = bool(self._local_bias is not None and self._local_bias != self._bias)
        composite_poi = self._is_l1_composite_poi_symbol()
        allowed_kinds = self._allowed_l1_zone_kinds()

        surviving: list[_PendingSetup] = []
        state_changed = False
        tol_inv = 0.0
        trig_frame = self._frames.get(self._trigger_tf)
        if trig_frame is not None and len(trig_frame) >= 14:
            trig_a = float(atr(trig_frame, period=14).iloc[-1])
            if math.isfinite(trig_a) and trig_a > 0:
                tol_inv = L1_RETEST_BREATHING_ATR * trig_a
        for item in self._setup_stack:
            z = item.zone
            invalidated = (
                (z.side == "buy" and c_last < z.lower - tol_inv)
                or (z.side == "sell" and c_last > z.upper + tol_inv)
                or (self._bias != z.side)
                or (allowed_kinds is not None and z.kind not in allowed_kinds)
            )
            if invalidated:
                state_changed = True
                continue
            if is_counter_local:
                if (z.side == "buy" and item.dr_pos > L1_DISCOUNT_PULLBACK_CAP) or (
                    z.side == "sell" and item.dr_pos < (1.0 - L1_DISCOUNT_PULLBACK_CAP)
                ):
                    state_changed = True
                    continue
            if item.stage == "candidate" and last_time > pd.Timestamp(z.formed_at):
                if l_last <= z.upper and h_last >= z.lower:
                    item.stage = "retest"
                    item.retest_at = last_time
                    state_changed = True
            surviving.append(item)

        frame9_win = frame9.tail(80).reset_index(drop=True)
        enriched_pois: list[EnrichedPOI] = [
            ep for ep in find_institutional_pois(
                frame9_win,
                self._bias,
                left=self._swing_left,
                strong_ob_only=True,
                composite_poi=composite_poi,
                max_prior_touches=L1_MAX_PRIOR_TOUCHES,
                reject_deep_mitigated=L1_REJECT_DEEP_MITIGATED,
                is_counter_local=is_counter_local,
                discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
            )
            if pd.Timestamp(ep.zone.formed_at) < last_time
            and (allowed_kinds is None or ep.zone.kind in allowed_kinds)
        ]

        existing_map = {(it.zone.kind, pd.Timestamp(it.zone.formed_at)): it for it in surviving}
        enriched_sorted = sorted(enriched_pois, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
        picked_eps = enriched_sorted[:L1_POI_STACK_SIZE]
        if len(enriched_sorted) > L1_POI_STACK_SIZE:
            extreme_ep = min(
                enriched_sorted,
                key=lambda ep: ep.zone.lower if self._bias == "buy" else -ep.zone.upper,
            )
            if extreme_ep not in picked_eps:
                picked_eps[-1] = extreme_ep

        new_stack: list[_PendingSetup] = []
        seen_keys: set[tuple[str, pd.Timestamp]] = set()
        for it in surviving:
            if it.stage == "retest":
                k_it = (it.zone.kind, pd.Timestamp(it.zone.formed_at))
                new_stack.append(it)
                seen_keys.add(k_it)

        for ep in picked_eps:
            k_ep = (ep.zone.kind, pd.Timestamp(ep.zone.formed_at))
            if k_ep in seen_keys:
                continue
            if k_ep in existing_map:
                cur_it = existing_map[k_ep]
                cur_it.has_ob_fvg_overlap = ep.has_ob_fvg_overlap
                cur_it.dr_pos = ep.dr_pos
                new_stack.append(cur_it)
            else:
                is_now_touch = (l_last <= ep.zone.upper and h_last >= ep.zone.lower)
                new_it = _PendingSetup(
                    zone=ep.zone,
                    stage="retest" if is_now_touch else "candidate",
                    retest_at=last_time if is_now_touch else None,
                    has_ob_fvg_overlap=ep.has_ob_fvg_overlap,
                    dr_pos=ep.dr_pos,
                )
                state_changed = True
                new_stack.append(new_it)
            seen_keys.add(k_ep)
            if len(new_stack) >= L1_POI_STACK_SIZE:
                break

        old_keys = [(it.zone.kind, pd.Timestamp(it.zone.formed_at), it.stage) for it in self._setup_stack]
        new_keys = [(it.zone.kind, pd.Timestamp(it.zone.formed_at), it.stage) for it in new_stack]
        self._setup_stack = new_stack[:L1_POI_STACK_SIZE]
        self._sync_primary_setup()

        if state_changed or old_keys != new_keys:
            self._persist_state()

        if self._setup is not None:
            if self._setup.stage == "candidate":
                self._record_gate(
                    "retest",
                    f"Waiting for a closed {self._setup_tf} retest of the setup zone stack ({len(self._setup_stack)} POIs).",
                    last_time,
                    {"zone": [self._setup.zone.lower, self._setup.zone.upper], "stack_size": len(self._setup_stack)},
                )
        elif is_counter_local:
            self._record_gate(
                "local_bias",
                f"SMC {self._setup_tf} is in pullback ({self._local_bias}) against {self._macro_tf} ({self._bias}); waiting for Discount Fresh POI.",
                last_time,
                {"macro_bias": self._bias, "local_bias": self._local_bias, "clean_bars": len(frame9)},
            )
        else:
            zone_label = "Order Block" if self._is_l1_ob_only_symbol() else "OB/FVG"
            self._record_gate(
                "zone",
                f"No fresh institutional {self._setup_tf} {zone_label} matches {self._bias} bias.",
                last_time,
                {"bias": self._bias, f"clean_{self._setup_tf}_bars": len(frame9)},
            )

    def _evaluate_candidate_order(
        self,
        flow_tag: str,
        cand_zone: SMCZone,
        cand_opp_tp: Decimal | None,
        quote: Quote,
        frame3: pd.DataFrame,
        frame9: pd.DataFrame,
        frame_macro: pd.DataFrame,
        macro_label: str,
        confirmation_close: pd.Timestamp | None,
        *,
        l1_has_mss: bool,
        record_gates: bool = True,
    ) -> tuple[Bias, Decimal, Decimal, Decimal, Decimal] | None:
        cand_side = cand_zone.side
        raw_spec = CENT_SYMBOL_SPECS.get(self.symbol)
        if raw_spec is None:
            sym_u = self.symbol.strip().upper()
            raw_spec = next((v for k, v in CENT_SYMBOL_SPECS.items() if k.upper() == sym_u), None)
        cand_entry = entry_price(cand_side, quote)
        if raw_spec is not None:
            tick_sz_en = Decimal(str(raw_spec["trade_tick_size"]))
            if tick_sz_en > 0:
                cand_entry = ((cand_entry / tick_sz_en).quantize(Decimal("1")) * tick_sz_en).quantize(tick_sz_en)
        is_l2 = flow_tag == "L2"
        swing_left_used = self._l2_swing_left if is_l2 else self._swing_left
        trig_tf_used = self._l2_trigger_tf if is_l2 else self._trigger_tf
        min_opp_rr = self._l2_min_opposing_rr if is_l2 else MIN_OPPOSING_RR
        max_opp_rr = self._l2_max_opposing_rr if is_l2 else MAX_OPPOSING_RR
        prim_rr = self._l2_primary_rr if is_l2 else self._primary_rr
        ov = self._flow_sl_tp_overrides(is_l2)
        cur_trig_atr = (
            float(atr(frame3, period=14).iloc[-1])
            if len(frame3) >= 14
            else float("nan")
        )
        try:
            raw_cand_stop = self._raw_structural_stop(
                cand_zone, frame3, flow_tag=flow_tag, atr_val=cur_trig_atr
            )
            if math.isfinite(cur_trig_atr) and cur_trig_atr > 0:
                raw_dist_f = (
                    float(cand_entry - raw_cand_stop)
                    if cand_side == "buy"
                    else float(raw_cand_stop - cand_entry)
                )
                max_chase_sl_mult = (
                    float(ov["max_sl_chase_atr"])
                    if ov.get("max_sl_chase_atr") is not None
                    else (MAX_SL_CHASE_ATR_L2 if is_l2 else MAX_SL_CHASE_ATR_L1)
                )
                if raw_dist_f > max_chase_sl_mult * cur_trig_atr:
                    chase_msg = (
                        f"SL cấu trúc quá rộng ({raw_dist_f / cur_trig_atr:.2f}x ATR > {max_chase_sl_mult:.2f}x ATR) "
                        "— lọc bỏ không mua/bán đuổi."
                    )
                    if record_gates:
                        self._entry_block_reason = chase_msg
                        details = {"raw_sl_atr": round(raw_dist_f / cur_trig_atr, 2), "flow": flow_tag}
                        self._record_gate("sl_chase_filter", chase_msg, confirmation_close, details)
                        self._record_candidate_rejection("sl_chase_filter", chase_msg, confirmation_close, details)
                    return None
            cand_stop = self._stop_price(
                cand_zone, frame3, entry=cand_entry, flow_tag=flow_tag, atr_val=cur_trig_atr
            )
            if raw_spec is not None:
                tick_sz = Decimal(str(raw_spec["trade_tick_size"]))
                if tick_sz > 0:
                    cand_stop = ((cand_stop / tick_sz).quantize(Decimal("1")) * tick_sz).quantize(tick_sz)
        except ValueError as exc:
            if record_gates:
                self._entry_block_reason = str(exc)
                self._record_gate("data_quality", str(exc), confirmation_close, {"flow": flow_tag})
                self._record_candidate_rejection("data_quality", str(exc), confirmation_close, {"flow": flow_tag})
            return None

        cand_risk = abs(cand_entry - cand_stop)
        if cand_risk <= 0:
            if record_gates:
                self._entry_block_reason = "Risk/reward is below 1:1."
                details = {"risk": str(cand_risk), "reward": "0", "flow": flow_tag}
                self._record_gate("risk_reward", self._entry_block_reason, confirmation_close, details)
                self._record_candidate_rejection("risk_reward", self._entry_block_reason, confirmation_close, details)
            return None

        if flow_tag == "L1":
            from .experimental_flows import _get_live_pit_external_pools

            pit_ext_l1 = (
                _get_live_pit_external_pools(self.symbol, pd.Timestamp(confirmation_close), frame9)
                if confirmation_close is not None
                else None
            )
            wall_block = liquidity_context.check_htf_wall_room_gate(
                self.symbol,
                cand_side,
                cand_entry,
                cand_risk,
                min_room_rr=Decimal("0.6"),
                htf_frame=frame9,
                external_pools=pit_ext_l1,
            )
            if wall_block:
                if record_gates:
                    self._entry_block_reason = wall_block
                    details = {"side": cand_side, "entry": str(cand_entry), "risk": str(cand_risk), "flow": flow_tag}
                    self._record_gate("htf_wall_room", wall_block, confirmation_close, details)
                    self._record_candidate_rejection("htf_wall_room", wall_block, confirmation_close, details)
                return None

        if is_l2 and self._uses_isolated_l2_paper():
            trap_code, trap_reason = None, None
        else:
            intact_obs_l1 = (
                find_order_blocks(frame9.tail(80).reset_index(drop=True), cand_side, left=swing_left_used)
                if (flow_tag == "L1" and not frame9.empty)
                else None
            )
            trap_code, trap_reason = check_smart_antitrap_shield(
                self.symbol,
                cand_side,
                flow_tag,
                frame3,
                confirm_time=confirmation_close,
                has_mss=l1_has_mss if flow_tag == "L1" else False,
                active_zone=cand_zone if flow_tag == "L1" else None,
                setup_frame=frame9,
                planned_stop=float(cand_stop),
                swing_left=swing_left_used,
                intact_obs=intact_obs_l1,
            )
        if trap_code and trap_reason:
            bar_iso = pd.Timestamp(frame3.iloc[-1]["datetime"]).isoformat() if not frame3.empty else None
            details = {
                "trap_code": trap_code,
                "flow": self._public_flow_label(is_l2),
                "side": cand_side,
                "entry": str(cand_entry),
                "stop": str(cand_stop),
                "sl_dist": str(cand_risk),
            }
            if record_gates:
                self._entry_block_reason = trap_reason
                self._record_gate("antitrap_shield", trap_reason, confirmation_close, details)
                self._record_candidate_rejection("antitrap_shield", trap_reason, confirmation_close, details)
            try:
                tuning_journal.append_event(
                    "blocked",
                    {
                        "symbol": self.symbol,
                        "gate": "antitrap_shield",
                        "reason": trap_reason,
                        "bar_time": bar_iso,
                        **details,
                    },
                )
            except Exception:
                pass
            return None

        min_reward = cand_risk * Decimal(str(min_opp_rr))
        max_reward = cand_risk * Decimal(str(max_opp_rr))
        trig_atr_val_tp = cur_trig_atr if math.isfinite(cur_trig_atr) else 0.0
        if math.isfinite(trig_atr_val_tp) and trig_atr_val_tp > 0:
            atr_tp_cap = Decimal(str(round(trig_atr_val_tp * 2.5, 6)))
            max_reward = min(max_reward, max(min_reward, atr_tp_cap))
        setup_tf_used = self._l2_setup_tf if is_l2 else self._setup_tf
        target = self._select_target(
            cand_side,
            cand_entry,
            frame9,
            frame_macro,
            macro_label,
            min_reward=min_reward,
            max_reward=max_reward,
            frame_trigger=frame3,
            setup_tf=setup_tf_used,
            trigger_tf=trig_tf_used,
            swing_left=swing_left_used,
        )
        default_reward = cand_risk * Decimal(str(prim_rr))
        if cand_opp_tp is not None and abs(cand_opp_tp - cand_entry) >= min_reward:
            opp_reward = abs(cand_opp_tp - cand_entry)
            if opp_reward > max_reward:
                target = cand_entry + max_reward if cand_side == "buy" else cand_entry - max_reward
            else:
                target = cand_opp_tp
        elif target is None:
            target = cand_entry + default_reward if cand_side == "buy" else cand_entry - default_reward
        else:
            reward = abs(target - cand_entry)
            if reward > max_reward:
                target = cand_entry + max_reward if cand_side == "buy" else cand_entry - max_reward
            elif reward < min_reward:
                target = cand_entry + min_reward if cand_side == "buy" else cand_entry - min_reward

        tf_mins = TIMEFRAMES.get(trig_tf_used, pd.Timedelta(minutes=15)).total_seconds() / 60.0
        tf_scale_f = round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)
        sym_upper = self.symbol.strip().upper()
        reg_atr15 = liquidity_context.get_symbol_regime_atr_15m(sym_upper, current_price=float(cand_entry))
        dyn_b = resolve_dynamic_sl_tp_bounds(
            sym_upper,
            tp_floor_override=ov.get("tp_floor"),
            tp_ceiling_override=ov.get("tp_ceiling"),
            tp_tf_scale=tf_scale_f,
            regime_atr_15m=reg_atr15,
            current_price=float(cand_entry),
        )
        tp_ceiling = Decimal(str(round(dyn_b["tp_ceiling"], 6)))
        tp_floor = Decimal(str(round(dyn_b["tp_floor"], 6)))

        reward = abs(target - cand_entry)
        if reward > tp_ceiling:
            target = cand_entry + tp_ceiling if cand_side == "buy" else cand_entry - tp_ceiling
        elif reward < tp_floor:
            target = cand_entry + tp_floor if cand_side == "buy" else cand_entry - tp_floor

        if math.isfinite(cur_trig_atr) and cur_trig_atr > 0:
            try:
                from .experimental_flows import _get_live_pit_external_pools

                pit_ext_tp = (
                    _get_live_pit_external_pools(self.symbol, pd.Timestamp(confirmation_close), frame9)
                    if confirmation_close is not None
                    else None
                )
                target = liquidity_context.adjust_tp_for_htf_barriers(
                    self.symbol,
                    cand_side,
                    cand_entry,
                    target,
                    cur_trig_atr,
                    min_reward=cand_risk * Decimal("1.2"),
                    htf_frame=frame9,
                    external_pools=pit_ext_tp,
                )
            except Exception:
                pass
        if raw_spec is not None:
            tick_sz_tp = Decimal(str(raw_spec["trade_tick_size"]))
            if tick_sz_tp > 0:
                target = ((target / tick_sz_tp).quantize(Decimal("1")) * tick_sz_tp).quantize(tick_sz_tp)
        return cand_side, cand_entry, cand_stop, cand_risk, target

    def _flow_params_dict(self, flow: str) -> dict[str, object]:
        if self._is_l2_flow_label(flow):
            return {
                "trigger_tf": self._l2_trigger_tf,
                "setup_tf": self._l2_setup_tf,
                "macro_tf": self._l2_macro_tf,
                "buffer_atr_mult": self._l2_buffer_atr_mult,
                "swing_left": self._l2_swing_left,
                "max_penetration_atr": self._max_penetration_atr,
                "min_wick_body_ratio": self._min_wick_body_ratio,
                "eqh_tolerance_atr": self._eqh_tolerance_atr,
                "min_penetration_atr": self._l2_min_penetration_atr,
                "primary_rr": self._l2_primary_rr,
                "min_opposing_rr": self._l2_min_opposing_rr,
                "max_opposing_rr": self._l2_max_opposing_rr,
                "min_pool_score": self._l2_min_pool_score,
            }
        return {
            "trigger_tf": self._trigger_tf,
            "setup_tf": self._setup_tf,
            "macro_tf": self._macro_tf,
            "displacement_mult": self._displacement_mult,
            "buffer_atr_mult": self._buffer_atr_mult,
            "swing_left": self._swing_left,
        }

    def _build_signal_ctx(
        self,
        flow: str,
        side: str,
        entry: Decimal,
        stop: Decimal,
        target: Decimal,
        frame3: pd.DataFrame,
        standalone_sfp: object,
        setup: object,
        decision_at: pd.Timestamp | None,
        *,
        execution_mode: str = "live_or_default",
    ) -> dict[str, object] | None:
        try:
            last = frame3.iloc[-1]
            atr_val = float(atr(frame3, period=14).iloc[-1])
            body = abs(float(last["close"]) - float(last["open"]))
            is_l2_flow = self._is_l2_flow_label(flow)
            pub_flow = self._public_flow_label(is_l2_flow)
            ctx: dict[str, object] = {
                "symbol": self.symbol,
                "flow": pub_flow,
                "mode": execution_mode,
                "side": side,
                "bar_time": None if decision_at is None else pd.Timestamp(decision_at).isoformat(),
                "entry": entry,
                "stop": stop,
                "target": target,
                "sl_dist": abs(entry - stop),
                "atr": atr_val,
                "body_atr": (body / atr_val) if atr_val > 0 else None,
                "params": self._flow_params_dict(flow),
            }
            if is_l2_flow and standalone_sfp is not None and atr_val > 0:
                swept = getattr(standalone_sfp, "swept_swing", None)
                pool = getattr(standalone_sfp, "liquidity_pool", None)
                body_safe = max(float(getattr(standalone_sfp, "body", 0.0)), 1e-9)
                ctx["pool_kind"] = None if pool is None else pool.kind
                ctx["tier"] = None if pool is None else pool.tier
                ctx["pool_score"] = None if pool is None else getattr(pool, "score", None)
                ctx["confluence_tags"] = [] if pool is None else list(getattr(pool, "confluence_tags", ()))
                if swept is not None:
                    ctx["pool_price"] = swept.price
                    ctx["pen_atr"] = abs(float(standalone_sfp.sweep_price) - float(swept.price)) / atr_val
                ctx["wick_ratio"] = float(standalone_sfp.rejection_wick) / body_safe
            if (not is_l2_flow) and setup is not None:
                zone = setup.zone
                ctx["zone_kind"] = zone.kind
                ctx["zone_lower"] = zone.lower
                ctx["zone_upper"] = zone.upper
            return ctx
        except Exception:
            return None

    def _evaluate_l2_sweep(
        self,
        *,
        frame3: pd.DataFrame,
        frame9: pd.DataFrame,
        frame_macro: pd.DataFrame,
        bias: Bias | None,
        confirmation_close: pd.Timestamp | None,
        decision_at: pd.Timestamp | None,
        px_dec: int,
        allow_l2_counter: bool,
    ) -> tuple[bool, float, SMCZone | None, object | None, Decimal | None]:
        l2_candidate = False
        l2_score = 0.0
        l2_zone: SMCZone | None = None
        standalone_sfp = None
        l2_target_opposing: Decimal | None = None
        if not self._is_l2_enabled():
            self._latest_sfp_status = "⏸️ Luồng 2 đang tạm dừng"
            return l2_candidate, l2_score, l2_zone, standalone_sfp, l2_target_opposing
        if frame3.empty or bias is None:
            return l2_candidate, l2_score, l2_zone, standalone_sfp, l2_target_opposing
        if self._requires_l2_london_ny_only() and confirmation_close is not None:
            c_utc = pd.to_datetime(confirmation_close, utc=True)
            if not (LONDON_NY_SESSION_START_HOUR_UTC <= int(c_utc.hour) < LONDON_NY_SESSION_END_HOUR_UTC):
                self._latest_sfp_status = "⏸️ Luồng 2 ngoài phiên Âu–Mỹ (06–20 UTC)"
                return l2_candidate, l2_score, l2_zone, standalone_sfp, l2_target_opposing

        c_last_price = float(frame3.iloc[-1]["close"])
        if confirmation_close is not None:
            from .experimental_flows import _get_live_pit_external_pools

            ext_pools = _get_live_pit_external_pools(self.symbol, pd.Timestamp(confirmation_close), frame9)
        else:
            ext_pools = liquidity_context.get_external_liquidity_pools(self.symbol, htf_frame=frame9)
        req_pool_score, ctx_guard_note = liquidity_context.get_effective_min_pool_score(
            self.symbol, c_last_price, confirmation_close
        )
        if self._l2_min_pool_score is not None:
            req_pool_score = max(float(self._l2_min_pool_score), float(req_pool_score) if ctx_guard_note else 0.0)
        standalone_sfp = find_standalone_sfp_sweep(
            frame_trigger=frame3,
            bias=bias,
            setup_frame=frame9,
            macro_frame=frame_macro,
            swing_left=self._l2_swing_left,
            max_penetration_atr=self._max_penetration_atr,
            min_wick_body_ratio=self._min_wick_body_ratio,
            eqh_tolerance_atr=self._eqh_tolerance_atr,
            min_pool_score=req_pool_score,
            external_pools=ext_pools,
            min_penetration_atr=self._l2_min_penetration_atr,
            allow_counter_setup=allow_l2_counter,
        )
        tier_tag = (
            f"[{standalone_sfp.liquidity_pool.tier.upper()} {standalone_sfp.liquidity_pool.score:.1f}đ] "
            if standalone_sfp.liquidity_pool
            else ""
        )
        pool_info = (
            f"{tier_tag}{standalone_sfp.liquidity_pool.name}"
            if standalone_sfp.liquidity_pool
            else ("SSL (đáy)" if bias == "buy" else "BSL (đỉnh)")
        )
        target_kind = "SSL (đáy)" if bias == "buy" else "BSL (đỉnh)"
        if standalone_sfp.is_sweep and standalone_sfp.swept_swing:
            if (
                self._l2_exclude_htf_swing
                and standalone_sfp.liquidity_pool
                and "HTF Swing" in (standalone_sfp.liquidity_pool.name or "")
            ):
                self._latest_sfp_status = (
                    f"🛡️ Bỏ qua {standalone_sfp.liquidity_pool.name} (chỉ bắt mốc cứng Map/Session)"
                )
                return l2_candidate, l2_score, l2_zone, standalone_sfp, l2_target_opposing
            self._latest_sfp_status = (
                f"✅ ĐÃ QUÉT {pool_info} {standalone_sfp.swept_swing.price:.{px_dec}f} "
                f"(Râu={standalone_sfp.rejection_wick:.{px_dec}f}) -> Kích hoạt SFP!"
            )
            if standalone_sfp.side == bias:
                l2_trig_tf = self._l2_trigger_tf if self._uses_independent_l2_timeframes() else self._trigger_tf
                l2_setup_tf = self._l2_setup_tf if self._uses_independent_l2_timeframes() else self._setup_tf
                l2_macro_tf = self._l2_macro_tf if self._uses_independent_l2_timeframes() else self._macro_tf
                l2_ctx = analyze_market_context(
                    frame3,
                    frame9,
                    frame_macro,
                    trigger_tf=l2_trig_tf,
                    setup_tf=l2_setup_tf,
                    macro_tf=l2_macro_tf,
                    swing_left=self._l2_swing_left,
                )
                l2_ctx_dec = evaluate_flow_context_gate(
                    l2_ctx,
                    poi_kind="sfp_sweep",
                    side=standalone_sfp.side,
                    trigger_tf=l2_trig_tf,
                )
                if not l2_ctx_dec.allowed:
                    self._latest_sfp_status = f"🧭 Khóa ngữ cảnh L2 ({l2_ctx.phase}): {l2_ctx_dec.reason}"
                    return l2_candidate, l2_score, l2_zone, standalone_sfp, l2_target_opposing
                l2_candidate = True
                l2_score = float(standalone_sfp.liquidity_pool.score) if standalone_sfp.liquidity_pool else 0.0
                self._funnel_counts["sfp_sweep"] = self._funnel_counts.get("sfp_sweep", 0) + 1
                l2_zone = SMCZone(
                    lower=standalone_sfp.sweep_price if standalone_sfp.side == "buy" else standalone_sfp.swept_swing.price,
                    upper=standalone_sfp.swept_swing.price if standalone_sfp.side == "buy" else standalone_sfp.sweep_price,
                    side=standalone_sfp.side,
                    kind="sfp_sweep",
                    formed_at=decision_at or pd.Timestamp.now(tz="UTC"),
                )
                if standalone_sfp.target_swing is not None and standalone_sfp.target_swing.price > 0:
                    l2_target_opposing = Decimal(str(round(standalone_sfp.target_swing.price, 5)))
        else:
            guard_suffix = f" | Guard:{ctx_guard_note} (>={req_pool_score:.1f}đ)" if ctx_guard_note else ""
            if standalone_sfp.target_swing is not None:
                dist = abs(c_last_price - standalone_sfp.target_swing.price)
                target_label = (
                    f"{tier_tag}{standalone_sfp.liquidity_pool.name}"
                    if standalone_sfp.liquidity_pool
                    else target_kind
                )
                self._latest_sfp_status = (
                    f"👀 Rình quét {target_label} {standalone_sfp.target_swing.price:.{px_dec}f} "
                    f"(cách {dist:.{px_dec}f} giá){guard_suffix}"
                )
            else:
                self._latest_sfp_status = (
                    f"🔍 Rình quét {target_kind} khung {self._l2_setup_tf}/{self._l2_macro_tf}{guard_suffix}"
                )
        return l2_candidate, l2_score, l2_zone, standalone_sfp, l2_target_opposing

    def _try_l2_independent_entry(
        self,
        quote: Quote,
        l2_frame3: pd.DataFrame,
        l2_frame9: pd.DataFrame,
        l2_frame_macro: pd.DataFrame,
    ) -> None:
        if l2_frame3.empty or self._l2_bias is None:
            return
        decision_at = pd.Timestamp(l2_frame3.iloc[-1]["datetime"])
        confirmation_close = decision_at + TIMEFRAMES[self._l2_trigger_tf]
        sym_upper_fmt = self.symbol.strip().upper()
        px_dec = (
            2
            if any(k in sym_upper_fmt for k in ("BTC", "XAU", "GOLD", "USTEC", "NAS100"))
            else (3 if any(k in sym_upper_fmt for k in ("JPY", "USOIL", "WTI")) else 5)
        )
        l2_macro_label = self._l2_macro_tf.upper() if not l2_frame_macro.empty else "H1"
        l2_candidate, _, l2_zone, standalone_sfp, l2_target_opposing = self._evaluate_l2_sweep(
            frame3=l2_frame3,
            frame9=l2_frame9,
            frame_macro=l2_frame_macro,
            bias=self._l2_bias,
            confirmation_close=confirmation_close,
            decision_at=decision_at,
            px_dec=px_dec,
            allow_l2_counter=self._allows_l2_counter_setup(),
        )
        if not l2_candidate or l2_zone is None:
            return
        l2_eval = self._evaluate_candidate_order(
            "L2",
            l2_zone,
            l2_target_opposing,
            quote,
            l2_frame3,
            l2_frame9,
            l2_frame_macro,
            l2_macro_label,
            confirmation_close,
            l1_has_mss=False,
            record_gates=not self._uses_isolated_l2_paper(),
        )
        if l2_eval is None:
            return
        l2_side, l2_entry, l2_stop, _, l2_target = l2_eval
        if self._uses_isolated_l2_paper():
            self._l2_ready_to_open = (l2_side, l2_stop, l2_target)
            self._l2_ready_deadline_mono = _time.monotonic() + QUOTE_FRESHNESS_RETRY_SECONDS
            self._l2_ready_stale_logged = False
            l2_ctx = self._build_signal_ctx(
                "L2", l2_side, l2_entry, l2_stop, l2_target, l2_frame3, standalone_sfp, None,
                confirmation_close, execution_mode=f"paper_{self._public_flow_label(True).lower()}",
            )
            self._l2_ready_ctx = l2_ctx
            if l2_ctx is not None:
                try:
                    tuning_journal.append_event("signal", l2_ctx)
                except Exception:
                    pass
        else:
            self._entry_block_reason = None
            self._record_gate(
                "signal_ready",
                f"SMC Standalone SFP Liquidity Sweep signal on {self._l2_trigger_tf} is ready.",
                confirmation_close,
                {"side": l2_side, "entry": str(l2_entry), "target": str(l2_target), "model": "standalone_sfp"},
            )
            existing_flow = str((getattr(self, "_ready_ctx", None) or {}).get("flow") or "").upper()
            if getattr(self, "_ready_to_open", None) is not None and existing_flow and not self._is_l2_flow_label(existing_flow):
                self._l2_live_ready_to_open = (l2_side, l2_stop, l2_target)
                self._l2_live_ready_deadline_mono = _time.monotonic() + QUOTE_FRESHNESS_RETRY_SECONDS
                self._l2_live_ready_stale_logged = False
                l2_live_ctx = self._build_signal_ctx(
                    "L2", l2_side, l2_entry, l2_stop, l2_target, l2_frame3, standalone_sfp, None, confirmation_close,
                )
                self._l2_live_ready_ctx = l2_live_ctx
                if l2_live_ctx is not None:
                    try:
                        tuning_journal.append_event("signal", l2_live_ctx)
                    except Exception:
                        pass
            else:
                self._ready_to_open = (l2_side, l2_stop, l2_target)
                self._ready_deadline_mono = _time.monotonic() + QUOTE_FRESHNESS_RETRY_SECONDS
                self._ready_stale_logged = False
                self._pending_l1_setup = None
                self._journal_signal(
                    "L2", l2_side, l2_entry, l2_stop, l2_target, l2_frame3, standalone_sfp, None, confirmation_close,
                )

    def _try_mss_entry(
        self,
        quote: Quote,
        frame3: pd.DataFrame,
        frame9: pd.DataFrame,
        frame_macro: pd.DataFrame,
    ) -> None:
        self._maybe_promote_3m_retest(frame3)
        setup = self._setup
        decision_at = (
            None if frame3.empty
            else pd.Timestamp(frame3.iloc[-1]["datetime"])
        )
        macro_label = (
            self._macro_tf.upper()
            if self._macro_tf in self._frames and not self._frames[self._macro_tf].empty
            else "H1"
        )
        if self._bias is None:
            self._record_gate(
                "local_bias",
                f"SMC requires a confirmed {self._macro_tf} macro structure bias.",
                decision_at,
                {"macro_bias": self._bias, "local_bias": self._local_bias},
            )
            return

        confirmation_close = (
            pd.Timestamp(frame3.iloc[-1]["datetime"]) + TIMEFRAMES[self._trigger_tf]
            if not frame3.empty
            else decision_at
        )

        sym_upper_fmt = self.symbol.strip().upper()
        px_dec = (
            2
            if any(k in sym_upper_fmt for k in ("BTC", "XAU", "GOLD", "USTEC", "NAS100"))
            else (3 if any(k in sym_upper_fmt for k in ("JPY", "USOIL", "WTI")) else 5)
        )
        forex_l2_only = self._is_forex_l2_only_symbol()
        l1_delegated = self._flow_delegated_to_unified(1)
        l2_delegated = self._flow_delegated_to_unified(2)
        l1_disabled = forex_l2_only or not self._is_l1_profile_enabled() or l1_delegated
        l2_shared_active = not self._uses_independent_l2_timeframes() and not l2_delegated
        if l1_disabled and not l2_shared_active:
            return
        ob_only = self._is_l1_ob_only_symbol()
        allowed_kinds = self._allowed_l1_zone_kinds()
        allow_l2_counter = self._allows_l2_counter_setup()

        l1_candidate = False
        l1_has_mss = False
        l1_zone: SMCZone | None = None
        l1_selected_setup: _PendingSetup | None = None
        l1_chased_too_far = False
        l1_exhausted_mss = False
        l1_setup_misaligned = False
        l1_outside_session = False
        l1_macro_e21_counter = False
        l1_macro_e21_diff_atr = 0.0
        if not l1_disabled and self._requires_l1_setup_alignment():
            setup_struct_bias = (
                determine_structure_bias(frame9.tail(60).reset_index(drop=True), left=self._swing_left)
                if not frame9.empty
                else None
            )
            if setup_struct_bias != self._bias:
                l1_setup_misaligned = True
        if not l1_disabled and self._requires_l1_london_ny_only() and confirmation_close is not None:
            c_utc = pd.to_datetime(confirmation_close, utc=True)
            if not (LONDON_NY_SESSION_START_HOUR_UTC <= int(c_utc.hour) < LONDON_NY_SESSION_END_HOUR_UTC):
                l1_outside_session = True
        max_cnt_e21_l1 = self._l1_max_macro_e21_counter_atr()
        if (
            not l1_disabled
            and max_cnt_e21_l1 is not None
            and self._bias in ("buy", "sell")
            and len(frame_macro) >= 21
        ):
            m_closes_l1 = frame_macro["close"].astype(float)
            m_e21_l1 = float(m_closes_l1.ewm(span=21, adjust=False).mean().iloc[-1])
            m_atr_l1 = float(atr(frame_macro, period=14).iloc[-1])
            m_c_l1 = float(m_closes_l1.iloc[-1])
            if math.isfinite(m_atr_l1) and m_atr_l1 > 0:
                l1_macro_e21_diff_atr = (
                    ((m_c_l1 - m_e21_l1) / m_atr_l1)
                    if self._bias == "sell"
                    else ((m_e21_l1 - m_c_l1) / m_atr_l1)
                )
                if l1_macro_e21_diff_atr > max_cnt_e21_l1:
                    l1_macro_e21_counter = True

        l1_runtime_allowed = (not self._initialized) or bool(self._enabled and not self._paused)
        if not l1_disabled and l1_runtime_allowed and not frame3.empty and confirmation_close is not None:
            if not self._setup_stack and setup is not None:
                self._setup_stack = [setup]
            c3_last = float(frame3.iloc[-1]["close"])
            trig_atr_l1 = float(atr(frame3, period=14).iloc[-1]) if len(frame3) >= 14 else float("nan")

            if self._setup_stack and math.isfinite(trig_atr_l1) and trig_atr_l1 > 0:
                kept_stack: list[_PendingSetup] = []
                expired_any = False
                trig_inv_enabled = self._requires_l1_trigger_invalidation()
                trig_inv_tol = L1_RETEST_BREATHING_ATR * trig_atr_l1
                trig_bar_open_l1 = pd.Timestamp(frame3.iloc[-1]["datetime"])
                for s_it in self._setup_stack:
                    if allowed_kinds is not None and s_it.zone.kind not in allowed_kinds:
                        expired_any = True
                        continue
                    z_it = s_it.zone
                    if trig_inv_enabled and trig_bar_open_l1 > pd.Timestamp(z_it.formed_at):
                        if (z_it.side == "buy" and c3_last < z_it.lower - trig_inv_tol) or (
                            z_it.side == "sell" and c3_last > z_it.upper + trig_inv_tol
                        ):
                            expired_any = True
                            continue
                    if (
                        s_it.stage == "retest"
                        and s_it.retest_at is not None
                        and confirmation_close > s_it.retest_at
                    ):
                        run_atr = (
                            (c3_last - z_it.upper) / trig_atr_l1
                            if z_it.side == "buy"
                            else (z_it.lower - c3_last) / trig_atr_l1
                        )
                        if run_atr > L1_EXPIRE_RUNAWAY_ATR:
                            expired_any = True
                            continue
                    kept_stack.append(s_it)
                if expired_any:
                    self._setup_stack = kept_stack
                    self._sync_primary_setup()
                    self._persist_state()
                    setup = self._setup

            active_setups = (
                []
                if (l1_setup_misaligned or l1_outside_session or l1_macro_e21_counter)
                else (list(self._setup_stack) if self._setup_stack else ([setup] if setup is not None else []))
            )
            retested_setups: list[_PendingSetup] = []
            for s in active_setups:
                if allowed_kinds is not None and s.zone.kind not in allowed_kinds:
                    continue
                if not (
                    s.stage == "retest"
                    and self._bias == s.zone.side
                    and s.retest_at is not None
                    and confirmation_close > s.retest_at
                    and not (
                        (s.zone.side == "buy" and c3_last < s.zone.lower)
                        or (s.zone.side == "sell" and c3_last > s.zone.upper)
                    )
                ):
                    continue
                if math.isfinite(trig_atr_l1) and trig_atr_l1 > 0:
                    chase_atr = (
                        (c3_last - s.zone.upper) / trig_atr_l1
                        if s.zone.side == "buy"
                        else (s.zone.lower - c3_last) / trig_atr_l1
                    )
                    if chase_atr > self._max_chase_atr:
                        l1_chased_too_far = True
                        continue
                retested_setups.append(s)

            if retested_setups:
                retested_setups.sort(
                    key=lambda s: (
                        not s.has_ob_fvg_overlap,
                        s.dr_pos if self._bias == "buy" else -s.dr_pos,
                    )
                )
                chosen_s = retested_setups[0]
                has_mss = has_mss_displacement(
                    frame3,
                    chosen_s.zone.side,
                    displacement_atr=self._displacement_mult,
                    swing_window=self._swing_left,
                )
                sfp_res = check_sfp_sweep_trigger(
                    frame3,
                    swing_left=self._swing_left,
                    max_penetration_atr=LIVE_SFP_TRIGGER[0],
                    min_wick_body_ratio=LIVE_SFP_TRIGGER[1],
                )
                o3_last = float(frame3.iloc[-1]["open"])
                l3_last = float(frame3.iloc[-1]["low"])
                h3_last = float(frame3.iloc[-1]["high"])
                body_atr_l1 = (
                    abs(c3_last - o3_last) / trig_atr_l1
                    if (math.isfinite(trig_atr_l1) and trig_atr_l1 > 0)
                    else 0.0
                )
                mss_not_exhausted = (not math.isfinite(body_atr_l1)) or (body_atr_l1 <= self._max_mss_body_atr)
                if has_mss and not mss_not_exhausted:
                    l1_exhausted_mss = True

                sfp_dir_ok = (c3_last >= o3_last) if chosen_s.zone.side == "buy" else (c3_last <= o3_last)
                if math.isfinite(trig_atr_l1) and trig_atr_l1 > 0:
                    sfp_near_poi = (
                        (l3_last <= chosen_s.zone.upper + L1_SFP_NEAR_POI_ATR * trig_atr_l1)
                        if chosen_s.zone.side == "buy"
                        else (h3_last >= chosen_s.zone.lower - L1_SFP_NEAR_POI_ATR * trig_atr_l1)
                    )
                else:
                    sfp_near_poi = True
                has_sfp = bool(
                    L1_ALLOW_SFP_WITHOUT_MSS
                    and sfp_res.is_sweep
                    and sfp_res.side == chosen_s.zone.side
                    and sfp_dir_ok
                    and sfp_near_poi
                )
                if (has_mss and mss_not_exhausted) or has_sfp:
                    l1_candidate = True
                    l1_has_mss = bool(has_mss)
                    l1_zone = chosen_s.zone
                    l1_selected_setup = chosen_s

        l2_candidate = False
        l2_score = 0.0
        l2_zone: SMCZone | None = None
        standalone_sfp = None
        l2_target_opposing: Decimal | None = None
        if l2_shared_active:
            l2_candidate, l2_score, l2_zone, standalone_sfp, l2_target_opposing = self._evaluate_l2_sweep(
                frame3=frame3,
                frame9=frame9,
                frame_macro=frame_macro,
                bias=self._bias,
                confirmation_close=confirmation_close,
                decision_at=decision_at,
                px_dec=px_dec,
                allow_l2_counter=allow_l2_counter,
            )

        if not l1_candidate and not l2_candidate:
            if forex_l2_only:
                gate_key = "retest"
                l1_info = "Tắt trên Forex (Chuyên biệt L2)"
            elif l1_setup_misaligned:
                gate_key = "local_bias"
                l1_info = f"Chờ cấu trúc {self._setup_tf} đồng pha với {self._macro_tf} ({self._bias})"
            elif l1_outside_session:
                gate_key = "session"
                l1_info = (
                    f"🌙 Ngủ sáng Á — chờ mở phiên 13:00 VN "
                    f"({LONDON_NY_SESSION_START_HOUR_UTC:02d}:00-{LONDON_NY_SESSION_END_HOUR_UTC:02d}:00 UTC)"
                )
            elif l1_macro_e21_counter:
                gate_key = "local_bias"
                l1_info = (
                    f"🛡️ Khiên EMA21 {self._macro_tf}: giá ngược EMA21 {l1_macro_e21_diff_atr:.2f}x ATR "
                    f"(>{(max_cnt_e21_l1 or 0.0):.2f}x) — chặn {str(self._bias).upper()} cản tàu"
                )
            elif setup is None:
                gate_key = "zone"
                l1_info = f"Chờ tạo {self._setup_tf} {'Order Block' if ob_only else 'OB/FVG'}"
            elif setup.stage != "retest" or self._bias != setup.zone.side:
                gate_key = "retest"
                l1_info = f"Chờ retest {setup.zone.kind.upper()} [{setup.zone.lower:.{px_dec}f} - {setup.zone.upper:.{px_dec}f}]"
            elif l1_chased_too_far:
                gate_key = "retest"
                l1_info = f"Giá rời xa {setup.zone.kind.upper()} (>{self._max_chase_atr:.1f} ATR), chống đu đỉnh — chờ hồi lại POI"
            elif l1_exhausted_mss:
                gate_key = "mss_displacement"
                l1_info = (
                    f"Nến MSS tại {setup.zone.kind.upper()} dãn biên cực đại (>{self._max_mss_body_atr:.2f} ATR) "
                    "— chống khớp Market đu đỉnh/bán đáy"
                )
            else:
                gate_key = "mss_displacement"
                l1_info = f"Đang retest {setup.zone.kind.upper()}, chờ đóng nến MSS phá cấu trúc"

            l2_info = self._latest_sfp_status
            gate_msg = f"Chuyên biệt L2: {l2_info}" if forex_l2_only else f"Song song: L1 ({l1_info}) | L2 ({l2_info})"

            self._record_gate(
                gate_key,
                gate_msg,
                decision_at,
                {
                    "gate": gate_key,
                    "luong_1": l1_info,
                    "luong_2": l2_info,
                    "setup_stage": "l2_only" if forex_l2_only else (setup.stage if setup else "none"),
                    "bias": self._bias,
                },
            )
            return

        if self._uses_isolated_l2_paper() and l2_candidate and l2_zone is not None:
            l2_eval = self._evaluate_candidate_order(
                "L2", l2_zone, l2_target_opposing, quote, frame3, frame9, frame_macro,
                macro_label, confirmation_close, l1_has_mss=False, record_gates=not l1_candidate,
            )
            if l2_eval is not None:
                l2_side, l2_entry, l2_stop, _, l2_target = l2_eval
                self._l2_ready_to_open = (l2_side, l2_stop, l2_target)
                self._l2_ready_deadline_mono = _time.monotonic() + QUOTE_FRESHNESS_RETRY_SECONDS
                self._l2_ready_stale_logged = False
                l2_ctx = self._build_signal_ctx(
                    "L2", l2_side, l2_entry, l2_stop, l2_target, frame3, standalone_sfp, setup,
                    confirmation_close, execution_mode="paper_b2" if self._is_btc_symbol() else "paper_l2",
                )
                self._l2_ready_ctx = l2_ctx
                if l2_ctx is not None:
                    try:
                        tuning_journal.append_event("signal", l2_ctx)
                    except Exception:
                        pass

        if self._uses_isolated_l1_paper() and l1_candidate and l1_zone is not None:
            l1_eval = self._evaluate_candidate_order(
                "L1", l1_zone, None, quote, frame3, frame9, frame_macro,
                macro_label, confirmation_close, l1_has_mss=l1_has_mss, record_gates=True,
            )
            if l1_eval is not None:
                l1_side, l1_entry, l1_stop, _, l1_target = l1_eval
                self._entry_block_reason = None
                self._l1_entry_block_reason = None
                self._record_gate(
                    "signal_ready",
                    f"SMC POI Retest Confirmation signal on {self._trigger_tf} is ready.",
                    confirmation_close,
                    {"side": l1_side, "entry": str(l1_entry), "target": str(l1_target), "model": "poi_retest"},
                )
                self._l1_ready_to_open = (l1_side, l1_stop, l1_target)
                self._l1_ready_deadline_mono = _time.monotonic() + QUOTE_FRESHNESS_RETRY_SECONDS
                self._l1_ready_stale_logged = False
                self._l1_pending_setup = l1_selected_setup
                l1_ctx = self._build_signal_ctx(
                    "L1", l1_side, l1_entry, l1_stop, l1_target, frame3, standalone_sfp, l1_selected_setup,
                    confirmation_close,
                    execution_mode=(
                        "paper_b1"
                        if self._is_btc_symbol()
                        else ("paper_j1" if self._is_jpy_symbol() else ("paper_x1" if self._is_xau_symbol() else "paper_l1"))
                    ),
                )
                self._l1_ready_ctx = l1_ctx
                if l1_ctx is not None:
                    try:
                        tuning_journal.append_event("signal", l1_ctx)
                    except Exception:
                        pass

        l1_wants_main = bool(l1_candidate and l1_zone is not None and not self._uses_isolated_l1_paper())
        l2_wants_main = bool(l2_candidate and l2_zone is not None and not self._uses_isolated_l2_paper())
        if not l1_wants_main and not l2_wants_main:
            return

        candidate_queue: list[tuple[str, SMCZone, Decimal | None]] = []
        if l1_wants_main and l2_wants_main:
            assert l1_zone is not None and l2_zone is not None
            if l2_score >= HIGH_CONVICTION_L2_SCORE:
                candidate_queue = [("L2", l2_zone, l2_target_opposing), ("L1", l1_zone, None)]
            else:
                candidate_queue = [("L1", l1_zone, None), ("L2", l2_zone, l2_target_opposing)]
        elif l1_wants_main and l1_zone is not None:
            candidate_queue = [("L1", l1_zone, None)]
        elif l2_wants_main and l2_zone is not None:
            candidate_queue = [("L2", l2_zone, l2_target_opposing)]

        ready_main_items: list[tuple[str, SMCZone, Bias, Decimal, Decimal, Decimal]] = []
        for flow_tag, cand_zone, cand_opp_tp in candidate_queue:
            res_eval = self._evaluate_candidate_order(
                flow_tag, cand_zone, cand_opp_tp, quote, frame3, frame9, frame_macro,
                macro_label, confirmation_close, l1_has_mss=l1_has_mss, record_gates=True,
            )
            if res_eval is None:
                continue
            c_side, c_entry, c_stop, _, c_target = res_eval
            ready_main_items.append((flow_tag, cand_zone, c_side, c_entry, c_stop, c_target))

        if not ready_main_items:
            return

        self._entry_block_reason = None
        prev_ready = getattr(self, "_ready_to_open", None)
        prev_ctx = getattr(self, "_ready_ctx", None)
        prev_flow = str((prev_ctx or {}).get("flow") or "").upper()
        if prev_ready is not None and self._is_l2_flow_label(prev_flow) and any(it[0] == "L1" for it in ready_main_items):
            self._l2_live_ready_to_open = prev_ready
            self._l2_live_ready_deadline_mono = getattr(self, "_ready_deadline_mono", 0.0)
            self._l2_live_ready_stale_logged = getattr(self, "_ready_stale_logged", False)
            self._l2_live_ready_ctx = prev_ctx

        selected_flow, active_zone, trade_side, entry, stop, target = ready_main_items[0]
        model_1_triggered = selected_flow == "L1"
        model_name = "POI Retest Confirmation" if model_1_triggered else "Standalone SFP Liquidity Sweep"
        self._record_gate(
            "signal_ready",
            f"SMC {model_name} signal on {self._trigger_tf} is ready.",
            confirmation_close,
            {
                "side": trade_side,
                "entry": str(entry),
                "target": str(target),
                "model": "poi_retest" if model_1_triggered else "standalone_sfp",
            },
        )
        self._ready_to_open = (trade_side, stop, target)
        self._ready_deadline_mono = _time.monotonic() + QUOTE_FRESHNESS_RETRY_SECONDS
        self._ready_stale_logged = False
        self._pending_l1_setup = l1_selected_setup if model_1_triggered else None
        self._journal_signal(
            "L1" if model_1_triggered else "L2", trade_side, entry, stop, target,
            frame3, standalone_sfp, l1_selected_setup if model_1_triggered else setup, confirmation_close,
        )

        if len(ready_main_items) > 1:
            sec_flow, _, sec_side, sec_entry, sec_stop, sec_target = ready_main_items[1]
            sec_is_l1 = sec_flow == "L1"
            self._l2_live_ready_to_open = (sec_side, sec_stop, sec_target)
            self._l2_live_ready_deadline_mono = _time.monotonic() + QUOTE_FRESHNESS_RETRY_SECONDS
            self._l2_live_ready_stale_logged = False
            if sec_is_l1:
                self._pending_l1_setup = l1_selected_setup
            sec_ctx = self._build_signal_ctx(
                "L1" if sec_is_l1 else "L2",
                sec_side,
                sec_entry,
                sec_stop,
                sec_target,
                frame3,
                standalone_sfp,
                l1_selected_setup if sec_is_l1 else setup,
                confirmation_close,
            )
            self._l2_live_ready_ctx = sec_ctx
            if sec_ctx is not None:
                try:
                    tuning_journal.append_event("signal", sec_ctx)
                except Exception:
                    pass

    def _journal_signal(
        self,
        flow: str,
        side: str,
        entry: Decimal,
        stop: Decimal,
        target: Decimal,
        frame3: pd.DataFrame,
        standalone_sfp: object,
        setup: object,
        decision_at: pd.Timestamp | None,
    ) -> None:
        self._ready_ctx = None
        try:
            last = frame3.iloc[-1]
            atr_val = float(atr(frame3, period=14).iloc[-1])
            body = abs(float(last["close"]) - float(last["open"]))
            is_l2_flow = self._is_l2_flow_label(flow)
            pub_flow = self._public_flow_label(is_l2_flow)
            ctx: dict[str, object] = {
                "symbol": self.symbol, "flow": pub_flow, "side": side,
                "bar_time": None if decision_at is None else pd.Timestamp(decision_at).isoformat(),
                "entry": entry, "stop": stop, "target": target, "sl_dist": abs(entry - stop),
                "atr": atr_val, "body_atr": (body / atr_val) if atr_val > 0 else None,
                "params": self._flow_params_dict(flow),
            }
            if is_l2_flow and standalone_sfp is not None and atr_val > 0:
                swept = getattr(standalone_sfp, "swept_swing", None)
                pool = getattr(standalone_sfp, "liquidity_pool", None)
                body_safe = max(float(getattr(standalone_sfp, "body", 0.0)), 1e-9)
                ctx["pool_kind"] = None if pool is None else pool.kind
                ctx["tier"] = None if pool is None else pool.tier
                ctx["pool_score"] = None if pool is None else getattr(pool, "score", None)
                ctx["confluence_tags"] = [] if pool is None else list(getattr(pool, "confluence_tags", ()))
                if swept is not None:
                    ctx["pool_price"] = swept.price
                    ctx["pen_atr"] = abs(float(standalone_sfp.sweep_price) - float(swept.price)) / atr_val
                ctx["wick_ratio"] = float(standalone_sfp.rejection_wick) / body_safe
            if (not is_l2_flow) and setup is not None:
                zone = setup.zone
                ctx["zone_kind"] = zone.kind
                ctx["zone_lower"] = zone.lower
                ctx["zone_upper"] = zone.upper
            self._ready_ctx = ctx
            tuning_journal.append_event("signal", ctx)
        except Exception:
            self._ready_ctx = None

    def _try_entry(self, quote: Quote) -> None:
        self._try_l2_paper_entry(quote)
        self._execute_main_ready_slot(quote, primary=True)
        self._execute_main_ready_slot(quote, primary=False)

    def _execute_main_ready_slot(self, quote: Quote, *, primary: bool) -> None:
        ready_attr = "_ready_to_open" if primary else "_l2_live_ready_to_open"
        ctx_attr = "_ready_ctx" if primary else "_l2_live_ready_ctx"
        deadline_attr = "_ready_deadline_mono" if primary else "_l2_live_ready_deadline_mono"
        stale_attr = "_ready_stale_logged" if primary else "_l2_live_ready_stale_logged"

        prepared = getattr(self, ready_attr, None)
        setattr(self, ready_attr, None)
        if prepared is None:
            return
        _ctx_gate = getattr(self, ctx_attr, None) or {}
        slot_is_l2 = self._is_l2_flow_label(_ctx_gate.get("flow"))
        pending_l1 = None
        if not slot_is_l2:
            pending_l1 = getattr(self, "_pending_l1_setup", None)
            self._pending_l1_setup = None

        if slot_is_l2:
            if not self._is_l2_enabled():
                setattr(self, ctx_attr, None)
                return
        elif self._initialized and not (self._enabled and not self._paused):
            setattr(self, ctx_attr, None)
            return

        side, stop, target = prepared
        reason = self._entry_gate_reason(quote, ctx_override=_ctx_gate)
        if reason:
            self._entry_block_reason = reason
            gate_name = self._entry_gate_name(reason)
            self._record_gate(gate_name, reason, self._latest_gate_timestamp(), {})
            self._record_candidate_rejection(gate_name, reason, self._latest_gate_timestamp(), {})
            can_retry_fresh = (
                gate_name == "quote_freshness"
                and reason == "A fresh quote is required."
                and _time.monotonic() <= getattr(self, deadline_attr, 0.0)
            )
            if can_retry_fresh:
                setattr(self, ready_attr, prepared)
                if not slot_is_l2:
                    self._pending_l1_setup = pending_l1
                if not getattr(self, stale_attr, False):
                    tuning_journal.append_event(
                        "blocked",
                        {"symbol": self.symbol, "gate": gate_name, "reason": reason, "flow": _ctx_gate.get("flow"), "side": _ctx_gate.get("side"), "retrying": True},
                    )
                    setattr(self, stale_attr, True)
                return
            tuning_journal.append_event(
                "blocked",
                {"symbol": self.symbol, "gate": gate_name, "reason": reason, "flow": _ctx_gate.get("flow"), "side": _ctx_gate.get("side")},
            )
            setattr(self, ctx_attr, None)
            if gate_name == "circuit_breaker":
                try:
                    from .notifier import notify_circuit_breaker_blocked

                    planned_entry = _ctx_gate.get("entry") if _ctx_gate.get("entry") is not None else entry_price(side, quote)
                    notify_circuit_breaker_blocked(
                        self.settings,
                        symbol=self.symbol,
                        side=side,
                        entry_price=planned_entry,
                        stop_loss=stop,
                        take_profit=target,
                        reason=reason,
                        flow=str(_ctx_gate["flow"]) if _ctx_gate.get("flow") is not None else None,
                        bar_time=str(_ctx_gate["bar_time"]) if _ctx_gate.get("bar_time") is not None else None,
                        context=_ctx_gate,
                    )
                except Exception as exc:
                    logger.debug("Lỗi gửi thông báo Telegram khi Circuit Breaker chặn entry: %s", exc)
            return

        if getattr(self, stale_attr, False):
            cur_entry = entry_price(side, quote)
            valid_stops = (stop < cur_entry < target) if side == "buy" else (target < cur_entry < stop)
            if not valid_stops:
                setattr(self, ctx_attr, None)
                setattr(self, stale_attr, False)
                return
        setattr(self, stale_attr, False)
        fill_origin = self._primary_origin_for_flow(is_l2=slot_is_l2)
        fill_flow = _ctx_gate.get("flow") or self._public_flow_label(is_l2=slot_is_l2)
        from .smc_risk import check_max_spread_gate, resolve_effective_trade_risk_fraction

        try:
            cur_entry_sp = entry_price(side, quote)
            sl_dist_sp: Decimal | float | None = abs(cur_entry_sp - stop)
        except (TypeError, ValueError, ArithmeticError):
            sl_dist_sp = None
        spread_reason = check_max_spread_gate(
            self.symbol,
            quote.bid,
            quote.ask,
            sl_dist_sp,
        )
        if spread_reason:
            self._entry_block_reason = spread_reason
            self._record_candidate_rejection("max_spread", spread_reason, self._latest_gate_timestamp(), {})
            tuning_journal.append_event(
                "blocked",
                {
                    "symbol": self.symbol,
                    "gate": "max_spread",
                    "reason": spread_reason,
                    "flow": fill_flow,
                    "side": side,
                },
            )
            setattr(self, ctx_attr, None)
            return

        quote_ts = pd.to_datetime(quote.time_msc, unit="ms", utc=True) if getattr(quote, "time_msc", 0) else None
        eff_risk_frac, thin_risk_note = resolve_effective_trade_risk_fraction(self.symbol, quote_ts)
        try:
            if thin_risk_note is not None:
                try:
                    position = self.executor.open_position_with_risk(
                        self.symbol,
                        side,
                        stop,
                        target,
                        origin=fill_origin,
                        risk_fraction=eff_risk_frac,
                    )
                except TypeError:
                    position = self.executor.open_position_with_risk(
                        self.symbol,
                        side,
                        stop,
                        target,
                        origin=fill_origin,
                    )
            else:
                position = self.executor.open_position_with_risk(
                    self.symbol,
                    side,
                    stop,
                    target,
                    origin=fill_origin,
                )
        except Exception as exc:
            self._entry_block_reason = str(exc)
            self._record_candidate_rejection(
                self._entry_gate_name(str(exc)), str(exc), self._latest_gate_timestamp(), {}
            )
            return
        self._record_fill(position, fill_origin, None)
        self._notify_boss_entry(
            position=position,
            quote=quote,
            flow_id=str(fill_flow),
            origin=fill_origin,
            is_live=self._executor_is_live(),
            is_l2=slot_is_l2,
        )
        tuning_journal.append_event(
            "filled",
            {"symbol": self.symbol, "position_id": position.position_id, "flow": fill_flow,
             "side": _ctx_gate.get("side"), "entry_price": position.entry_price,
             "stop_loss": position.stop_loss, "take_profit": position.take_profit},
        )
        setattr(self, ctx_attr, None)
        if not slot_is_l2:
            if pending_l1 is not None and self._setup_stack:
                self._setup_stack = [it for it in self._setup_stack if it is not pending_l1]
                self._sync_primary_setup()
            elif self._is_l1_flow_label(_ctx_gate.get("flow")):
                self._setup = None
                self._setup_stack.clear()
        self._entry_block_reason = None
        self._persist_state()

    def _isolated_paper_gate_reason(self, quote: Quote, *, is_l2: bool) -> str | None:
        flow_lbl = self._public_flow_label(is_l2=is_l2)
        executor = self._l2_executor if is_l2 else self._l1_executor
        store = self._l2_store if is_l2 else self._l1_store
        if executor is None or store is None:
            return f"{flow_lbl} Paper executor is unavailable."
        if not getattr(executor, "recovery_complete", True):
            return f"{flow_lbl} Paper recovery is incomplete."
        age_method = getattr(self.market_data, "get_quote_age_seconds", None)
        age = age_method(quote.symbol) if callable(age_method) else None
        if age is None or age > MAX_QUOTE_AGE_SECONDS:
            return "A fresh quote is required."
        if not is_l2:
            news_block = liquidity_context.check_news_blackout(
                self.symbol, pd.to_datetime(quote.time_msc, unit="ms", utc=True)
            )
            if news_block:
                return news_block
        open_iso = [
            p for p in store.get_open_positions()
            if p.symbol.casefold() == self.symbol.casefold()
        ]
        if open_iso:
            return f"A {flow_lbl} Paper position for {self.symbol} is already open."
        return None

    def _l1_paper_gate_reason(self, quote: Quote) -> str | None:
        return self._isolated_paper_gate_reason(quote, is_l2=False)

    def _l2_paper_gate_reason(self, quote: Quote) -> str | None:
        return self._isolated_paper_gate_reason(quote, is_l2=True)

    def _try_isolated_paper_entry(self, quote: Quote, *, is_l2: bool) -> None:
        if is_l2:
            uses_iso = self._uses_isolated_l2_paper()
            ready_attr, deadline_attr = "_l2_ready_to_open", "_l2_ready_deadline_mono"
            stale_attr, ctx_attr = "_l2_ready_stale_logged", "_l2_ready_ctx"
            block_attr = "_l2_entry_block_reason"
            executor = self._l2_executor
            paper_mode = f"paper_{self._public_flow_label(True).lower()}"
            pending_l1 = None
        else:
            uses_iso = self._uses_isolated_l1_paper()
            ready_attr, deadline_attr = "_l1_ready_to_open", "_l1_ready_deadline_mono"
            stale_attr, ctx_attr = "_l1_ready_stale_logged", "_l1_ready_ctx"
            block_attr = "_l1_entry_block_reason"
            executor = self._l1_executor
            paper_mode = f"paper_{self._public_flow_label(False).lower()}"
            pending_l1 = getattr(self, "_l1_pending_setup", None)
            self._l1_pending_setup = None

        prepared = getattr(self, ready_attr, None)
        setattr(self, ready_attr, None)
        if prepared is None or not uses_iso or executor is None:
            return
        if (not is_l2) and self._initialized and not (self._enabled and not self._paused):
            setattr(self, ctx_attr, None)
            return
        side, stop, target = prepared
        reason = self._isolated_paper_gate_reason(quote, is_l2=is_l2)
        pub_flow = self._public_flow_label(is_l2=is_l2)
        if reason:
            setattr(self, block_attr, reason)
            if not is_l2:
                self._entry_block_reason = reason
            gate_name = self._entry_gate_name(reason)
            can_retry_fresh = (
                gate_name == "quote_freshness"
                and reason == "A fresh quote is required."
                and _time.monotonic() <= getattr(self, deadline_attr, 0.0)
            )
            if can_retry_fresh:
                setattr(self, ready_attr, prepared)
                if not is_l2:
                    self._l1_pending_setup = pending_l1
                if not getattr(self, stale_attr, False):
                    ctx = getattr(self, ctx_attr, None) or {}
                    tuning_journal.append_event(
                        "blocked",
                        {
                            "symbol": self.symbol,
                            "gate": gate_name,
                            "reason": reason,
                            "flow": pub_flow,
                            "mode": paper_mode,
                            "side": ctx.get("side"),
                            "retrying": True,
                        },
                    )
                    setattr(self, stale_attr, True)
                return
            ctx = getattr(self, ctx_attr, None) or {}
            tuning_journal.append_event(
                "blocked",
                {
                    "symbol": self.symbol,
                    "gate": gate_name,
                    "reason": reason,
                    "flow": pub_flow,
                    "mode": paper_mode,
                    "side": ctx.get("side"),
                },
            )
            setattr(self, ctx_attr, None)
            return

        if getattr(self, stale_attr, False):
            cur_entry = entry_price(side, quote)
            valid_stops = (stop < cur_entry < target) if side == "buy" else (target < cur_entry < stop)
            if not valid_stops:
                setattr(self, ctx_attr, None)
                setattr(self, stale_attr, False)
                return
        setattr(self, stale_attr, False)
        from .smc_risk import check_max_spread_gate, resolve_effective_trade_risk_fraction

        try:
            cur_entry_iso = entry_price(side, quote)
            sl_dist_iso: Decimal | float | None = abs(cur_entry_iso - stop)
        except (TypeError, ValueError, ArithmeticError):
            sl_dist_iso = None
        spread_reason_iso = check_max_spread_gate(
            self.symbol,
            quote.bid,
            quote.ask,
            sl_dist_iso,
        )
        if spread_reason_iso:
            setattr(self, block_attr, spread_reason_iso)
            if not is_l2:
                self._entry_block_reason = spread_reason_iso
            tuning_journal.append_event(
                "blocked",
                {
                    "symbol": self.symbol,
                    "gate": "max_spread",
                    "reason": spread_reason_iso,
                    "flow": pub_flow,
                    "mode": paper_mode,
                    "side": side,
                },
            )
            setattr(self, ctx_attr, None)
            return

        quote_ts_iso = pd.to_datetime(quote.time_msc, unit="ms", utc=True) if getattr(quote, "time_msc", 0) else None
        eff_risk_iso, thin_risk_iso = resolve_effective_trade_risk_fraction(self.symbol, quote_ts_iso)
        try:
            if thin_risk_iso is not None:
                try:
                    position = executor.open_position_with_risk(
                        self.symbol,
                        side,
                        stop,
                        target,
                        risk_fraction=eff_risk_iso,
                    )
                except TypeError:
                    position = executor.open_position_with_risk(
                        self.symbol,
                        side,
                        stop,
                        target,
                    )
            else:
                position = executor.open_position_with_risk(
                    self.symbol,
                    side,
                    stop,
                    target,
                )
            setattr(self, block_attr, None)
            if not is_l2:
                self._entry_block_reason = None
                self._record_fill(position, self._primary_origin_for_flow(is_l2=False), None)
                if pending_l1 is not None and self._setup_stack:
                    self._setup_stack = [it for it in self._setup_stack if it is not pending_l1]
                    self._sync_primary_setup()
                else:
                    self._setup = None
                    self._setup_stack.clear()
                self._persist_state()
            logger.info(
                "🧪 [%s PAPER] Mở lệnh mô phỏng độc lập: %s %s, Vol=%s, Entry=%s, SL=%s, TP=%s",
                pub_flow, position.side.upper(), position.symbol, position.volume,
                position.entry_price, position.stop_loss, position.take_profit,
            )
            tuning_journal.append_event(
                "filled",
                {
                    "symbol": self.symbol,
                    "position_id": position.position_id,
                    "flow": pub_flow,
                    "mode": paper_mode,
                    "side": position.side,
                    "entry_price": position.entry_price,
                    "stop_loss": position.stop_loss,
                    "take_profit": position.take_profit,
                },
            )
            self._notify_boss_entry(
                position=position,
                quote=quote,
                flow_id=str(pub_flow),
                origin=self._primary_origin_for_flow(is_l2=is_l2),
                is_live=False,
                is_l2=is_l2,
            )
        except Exception as exc:
            setattr(self, block_attr, str(exc))
            if not is_l2:
                self._entry_block_reason = str(exc)
            logger.debug("[%s] %s Paper entry skipped: %s", self.symbol, pub_flow, exc)
        finally:
            setattr(self, ctx_attr, None)

    def _try_l1_paper_entry(self, quote: Quote) -> None:
        self._try_isolated_paper_entry(quote, is_l2=False)

    def _try_l2_paper_entry(self, quote: Quote) -> None:
        self._try_isolated_paper_entry(quote, is_l2=True)

    def _entry_gate_name(self, reason: str) -> str:
        text = reason.casefold()
        if text.startswith("execution blocked"):
            return "execution_blocked"
        if "news blackout" in text:
            return "news_blackout"
        if "htf wall" in text:
            return "htf_wall_room"
        if "circuit breaker" in text or "cooldown" in text:
            return "circuit_breaker"
        if "session loss" in text or "daily loss" in text:
            return "daily_loss"
        if "fresh" in text or "quote" in text:
            return "quote_freshness"
        if "risk" in text or "budget" in text or "position" in text:
            return "risk_budget"
        return "recovery"

    def _record_candidate_rejection(
        self,
        gate: str,
        reason: str,
        timestamp: pd.Timestamp | None,
        measurements: dict[str, object],
    ) -> None:
        at = None if timestamp is None else pd.Timestamp(timestamp).isoformat()
        self._record_diagnostic(
            "candidate_rejected",
            timestamp,
            {"gate": gate, "reason": reason, **measurements},
            key=("rejected", at, gate, reason),
        )

    def _latest_gate_timestamp(self) -> pd.Timestamp | None:
        if self._latest_gate is None or self._latest_gate.get("timestamp") is None:
            return None
        return pd.Timestamp(str(self._latest_gate["timestamp"]))

    def _notify_boss_entry(
        self,
        *,
        position: Any,
        quote: Quote,
        flow_id: str,
        origin: str,
        is_live: bool,
        is_l2: bool,
    ) -> None:
        if self._boss_flow is None:
            return
        try:
            from .boss_flow import build_signal_review_payload

            htf_tf = self._l2_macro_tf if is_l2 else self._macro_tf
            mtf_tf = self._l2_setup_tf if is_l2 else self._setup_tf
            ltf_tf = self._l2_trigger_tf if is_l2 else self._trigger_tf
            sig_id = f"{flow_id}:{position.position_id}"
            aux_fn = getattr(self._boss_flow, "resolve_runtime_aux_context", None)
            aux_kwargs: dict[str, Any] = {}
            if callable(aux_fn):
                try:
                    loaded_aux = aux_fn(
                        self.symbol,
                        ltf_tf=ltf_tf,
                        mtf_tf=mtf_tf,
                        as_of=int(quote.time_msc),
                    )
                    if isinstance(loaded_aux, dict):
                        aux_kwargs = loaded_aux
                except Exception as aux_exc:
                    logger.warning(
                        "⚠️ [%s] Lỗi nạp ngữ cảnh phụ trợ cho Boss (tiếp tục gửi payload cơ bản): %s",
                        flow_id,
                        aux_exc,
                    )
            cur_micro = aux_kwargs.get("micro_df")
            has_micro = isinstance(cur_micro, pd.DataFrame) and not cur_micro.empty
            if not has_micro and aux_kwargs.get("micro_tf"):
                own_micro = self._frames.get(str(aux_kwargs["micro_tf"]))
                if isinstance(own_micro, pd.DataFrame) and not own_micro.empty:
                    aux_kwargs["micro_df"] = own_micro
            payload = build_signal_review_payload(
                signal_id=sig_id,
                mode="live" if is_live else "paper",
                as_of=int(quote.time_msc),
                symbol=self.symbol,
                bid=float(quote.bid),
                ask=float(quote.ask),
                htf_tf=htf_tf,
                mtf_tf=mtf_tf,
                ltf_tf=ltf_tf,
                htf_df=self._frames.get(htf_tf),
                mtf_df=self._frames.get(mtf_tf),
                ltf_df=self._frames.get(ltf_tf),
                min_net_rr=1.5,
                **aux_kwargs,
            )
            self._boss_flow.enqueue_entry(
                {
                    "flow_id": flow_id,
                    "origin_flow_id": flow_id,
                    "origin": origin,
                    "position_id": str(position.position_id),
                    "allow_late_refresh": True,
                    "raw_timeframes": {
                        "htf": htf_tf,
                        "mtf": mtf_tf,
                        "ltf": ltf_tf,
                    },
                    "payload": payload,
                }
            )
        except Exception as exc:
            logger.warning("⚠️ [%s] Lỗi gửi tín hiệu tới Boss: %s", flow_id, exc)
            rec_err = getattr(self._boss_flow, "record_notify_error", None)
            if callable(rec_err):
                try:
                    rec_err(flow_id, str(exc))
                except Exception:
                    pass

    def _record_fill(
        self, position: PaperPosition, origin: str, cycle_id: str | None = None
    ) -> None:
        self._funnel_counts["fills"] += 1
        self._record_diagnostic(
            "fill",
            pd.to_datetime(position.opened_at_msc, unit="ms", utc=True),
            {
                "position_id": position.position_id,
                "origin": origin,
                "cycle_id": cycle_id,
                "side": position.side,
                "volume": str(position.volume),
                "entry_price": str(position.entry_price),
                "stop_loss": str(position.stop_loss),
                "take_profit": str(position.take_profit),
            },
            key=("fill", position.position_id),
        )

    def _rolling_fill_count(self) -> int:
        now_msc = (
            self._last_quote.time_msc
            if self._last_quote is not None
            else int(datetime.now(timezone.utc).timestamp() * 1000)
        )
        cutoff = now_msc - 60 * 60 * 1000
        if self._uses_isolated_l1_paper() and self._l1_store is not None:
            l1_positions = [
                *self._l1_store.get_open_positions(),
                *(trade.position for trade in self._l1_store.get_history(limit=10_000)),
            ]
            return sum(
                1 for pos in l1_positions
                if pos.symbol.casefold() == self.symbol.casefold() and pos.opened_at_msc >= cutoff
            )
        origins = self._matching_origins_for_flow(is_l2=False)
        method = getattr(self.store, "get_auto_fills_opened_since", None)
        if callable(method):
            return sum(method(cutoff, origin=orig) for orig in origins)
        positions = [
            *self.store.get_open_positions(),
            *(trade.position for trade in self.store.get_history(limit=10_000)),
        ]
        return sum(
            1 for position in positions
            if position.opened_at_msc >= cutoff
            and self.store.get_position_origin(position.position_id) in origins
        )

    def _entry_gate_reason(
        self, quote: Quote, ctx_override: dict[str, object] | None = None
    ) -> str | None:
        reason = self._recovery_block_reason()
        if reason:
            return reason
        if quote.symbol.casefold() != self.symbol.casefold():
            return "Quote does not match the selected symbol."
        eff_ctx = ctx_override if ctx_override is not None else (getattr(self, "_ready_ctx", None) or {})
        _gate_flow = str(eff_ctx.get("flow") or "").upper()
        blocked_msg = self._execution_block_reason(is_l2=self._is_l2_flow_label(_gate_flow))
        if blocked_msg:
            return blocked_msg
        age_method = getattr(self.market_data, "get_quote_age_seconds", None)
        age = age_method(quote.symbol) if callable(age_method) else None
        if age is None or age > MAX_QUOTE_AGE_SECONDS:
            return "A fresh quote is required."
        news_block = liquidity_context.check_news_blackout(
            self.symbol, pd.to_datetime(quote.time_msc, unit="ms", utc=True)
        )
        if news_block:
            return news_block
        positions = [
            p for p in self.store.get_open_positions()
            if p.symbol.casefold() == self.symbol.casefold()
        ]
        if positions:
            want_is_l2 = self._is_l2_flow_label(_gate_flow)
            want_origin = self._primary_origin_for_flow(is_l2=want_is_l2)
            matching_origins = self._matching_origins_for_flow(is_l2=want_is_l2)
            for p in positions:
                try:
                    p_orig = self.store.get_position_origin(p.position_id)
                except Exception:
                    p_orig = "auto_smc"
                if p_orig in matching_origins:
                    return f"A paper position for {self.symbol} ({want_origin}) is already open."
        return None

    def _select_target(
        self,
        side: Bias,
        entry: Decimal,
        frame9: pd.DataFrame,
        frame_macro: pd.DataFrame,
        macro_label: str = "H1",
        min_reward: Decimal | None = None,
        max_reward: Decimal | None = None,
        frame_trigger: pd.DataFrame | None = None,
        setup_tf: str | None = None,
        trigger_tf: str | None = None,
        swing_left: int | None = None,
    ) -> Decimal | None:
        eff_setup_tf = setup_tf or self._setup_tf
        eff_trig_tf = trigger_tf or self._trigger_tf
        setup_label = "9m" if eff_setup_tf == "9min" else eff_setup_tf
        candidates = []
        candidates.append((frame9, eff_setup_tf))
        if setup_label != eff_setup_tf:
            candidates.append((frame9, setup_label))
        candidates.append((frame_macro, macro_label))
        if macro_label != "H4":
            candidates.append((frame_macro, "H4"))
        if frame_trigger is not None and not frame_trigger.empty:
            candidates.append((frame_trigger, eff_trig_tf))
        elif eff_trig_tf in self._frames and not self._frames[eff_trig_tf].empty:
            candidates.append((self._frames[eff_trig_tf], eff_trig_tf))
        fallback: Decimal | None = None
        for frame, timeframe in candidates:
            if frame.empty:
                continue
            target_zones = self._liquidity_zones(frame, side, timeframe, swing_left=swing_left)
            pools, _ = build_pools_for_frame(frame, target_zones, timeframe=timeframe)
            targets = [
                self._pool_target(pool, side, entry)
                for pool in pools
            ]
            valid = [target for target in targets if target is not None]
            if not valid:
                continue
            nearest = min(valid, key=lambda value: abs(value - entry))
            if fallback is None:
                fallback = nearest
            if min_reward is None:
                return nearest
            qualifying = [
                target for target in valid
                if abs(target - entry) >= min_reward
            ]
            if max_reward is not None:
                qualifying_in_range = [
                    t for t in qualifying
                    if abs(t - entry) <= max_reward
                ]
                if qualifying_in_range:
                    return min(qualifying_in_range, key=lambda value: abs(value - entry))
            if qualifying:
                return min(qualifying, key=lambda value: abs(value - entry))
        return fallback

    def _liquidity_zones(
        self,
        frame: pd.DataFrame,
        side: Bias,
        timeframe: str,
        swing_left: int | None = None,
    ) -> list[Zone]:
        kind = "high" if side == "buy" else "low"
        target_bias = "sell" if side == "buy" else "buy"
        left_val = self._swing_left if swing_left is None else int(swing_left)
        return [
            Zone(
                lower=swing.price,
                upper=swing.price,
                kind="pivot",
                bias=target_bias,
                timeframe=timeframe,
                label=f"{timeframe} {kind} liquidity",
            )
            for swing in confirmed_swings(frame, left=left_val, right=left_val)
            if swing.kind == kind
        ]

    @staticmethod
    def _pool_target(
        pool: LiquidityPool,
        side: Bias,
        entry: Decimal,
    ) -> Decimal | None:
        lower = Decimal(str(pool.lower))
        upper = Decimal(str(pool.upper))
        if side == "buy":
            levels = [level for level in (lower, upper) if level > entry]
            return min(levels) if levels else None
        levels = [level for level in (lower, upper) if level < entry]
        return max(levels) if levels else None

    def _raw_structural_stop(
        self,
        zone: SMCZone,
        frame3: pd.DataFrame,
        flow_tag: str = "L1",
        *,
        atr_val: float | None = None,
    ) -> Decimal:
        is_l2 = flow_tag == "L2" or str(getattr(zone, "kind", "")).lower() == "sfp_sweep"
        trig_tf_used = self._l2_trigger_tf if is_l2 else self._trigger_tf
        buf_mult_used = self._l2_buffer_atr_mult if is_l2 else self._buffer_atr_mult
        swing_left_used = self._l2_swing_left if is_l2 else self._swing_left
        if len(frame3) < 14:
            raise ValueError(f"{trig_tf_used} ATR(14) requires 14 closed candles.")
        current_atr = float(atr(frame3, period=14).iloc[-1]) if atr_val is None else float(atr_val)
        if not math.isfinite(current_atr) or current_atr <= 0:
            raise ValueError(f"{trig_tf_used} ATR(14) is unavailable.")
        ov = self._flow_sl_tp_overrides(is_l2)
        atr_dec = Decimal(str(round(current_atr, 6)))
        buffer = atr_dec * Decimal(str(buf_mult_used))
        eff_buf_cap = ov["buffer_cap_atr"] if ov.get("buffer_cap_atr") is not None else EFFECTIVE_BUFFER_CAP_ATR
        local_buffer = min(buffer, atr_dec * Decimal(str(eff_buf_cap)))

        retest_window = min(len(frame3), max(6, swing_left_used * 3))
        recent = frame3.tail(retest_window)
        include_zone_edge = str(getattr(zone, "kind", "")).lower() != "sfp_sweep"

        z_lo_f = float(zone.lower)
        z_hi_f = float(zone.upper)
        if not (math.isfinite(z_lo_f) and math.isfinite(z_hi_f)):
            raise ValueError("Zone bounds are non-finite.")
        zone_width = z_hi_f - z_lo_f
        if include_zone_edge and zone_width > THICK_ZONE_CE_THRESHOLD_ATR * current_atr:
            zone_anchor = Decimal(str(round(0.5 * (z_lo_f + z_hi_f), 6)))
        else:
            zone_anchor = Decimal(str(z_lo_f if zone.side == "buy" else z_hi_f))
        zone_protective = zone_anchor - local_buffer if zone.side == "buy" else zone_anchor + local_buffer

        if zone.side == "buy":
            loc_low_f = float(recent["low"].min())
            if not math.isfinite(loc_low_f):
                raise ValueError("Recent low is non-finite.")
            local_lowest = Decimal(str(loc_low_f))
            stop_candidate = local_lowest - local_buffer
            if include_zone_edge:
                stop_candidate = min(stop_candidate, zone_protective)
        else:
            loc_high_f = float(recent["high"].max())
            if not math.isfinite(loc_high_f):
                raise ValueError("Recent high is non-finite.")
            local_highest = Decimal(str(loc_high_f))
            stop_candidate = local_highest + local_buffer
            if include_zone_edge:
                stop_candidate = max(stop_candidate, zone_protective)
        return stop_candidate

    def _stop_price(
        self,
        zone: SMCZone,
        frame3: pd.DataFrame,
        entry: Decimal | None = None,
        flow_tag: str = "L1",
        *,
        atr_val: float | None = None,
    ) -> Decimal:
        is_l2 = flow_tag == "L2" or str(getattr(zone, "kind", "")).lower() == "sfp_sweep"
        trig_tf_used = self._l2_trigger_tf if is_l2 else self._trigger_tf
        buf_mult_used = self._l2_buffer_atr_mult if is_l2 else self._buffer_atr_mult
        if len(frame3) < 14:
            raise ValueError(f"{trig_tf_used} ATR(14) requires 14 closed candles.")
        current_atr = float(atr(frame3, period=14).iloc[-1]) if atr_val is None else float(atr_val)
        if not math.isfinite(current_atr) or current_atr <= 0:
            raise ValueError(f"{trig_tf_used} ATR(14) is unavailable.")
        atr_dec = Decimal(str(round(current_atr, 6)))
        buffer = atr_dec * Decimal(str(buf_mult_used))
        z_edge_f = float(zone.lower if zone.side == "buy" else zone.upper)
        if not math.isfinite(z_edge_f):
            raise ValueError("Zone edge is non-finite.")
        zone_edge = Decimal(str(z_edge_f))
        zone_stop = zone_edge - buffer if zone.side == "buy" else zone_edge + buffer

        if entry is None:
            return zone_stop

        stop_candidate = self._raw_structural_stop(zone, frame3, flow_tag=flow_tag, atr_val=current_atr)

        ov = self._flow_sl_tp_overrides(is_l2)
        tf_mins = TIMEFRAMES.get(trig_tf_used, pd.Timedelta(minutes=15)).total_seconds() / 60.0
        max_tf_scale_f = round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)
        eff_max_sl_atr = ov["max_sl_atr"] if ov.get("max_sl_atr") is not None else (MAX_SL_ATR_L2 if is_l2 else MAX_SL_ATR_L1)
        atr_sl_cap = atr_dec * Decimal(str(eff_max_sl_atr))

        sym_upper = self.symbol.strip().upper()
        rprof = get_risk_profile(sym_upper)
        reg_atr15 = liquidity_context.get_symbol_regime_atr_15m(sym_upper, current_price=float(entry))
        dyn_b = resolve_dynamic_sl_tp_bounds(
            sym_upper,
            sl_min_override=ov.get("sl_min_dist"),
            sl_max_override=ov.get("sl_max_dist"),
            max_tf_scale=max_tf_scale_f,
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
            if "datetime" in frame3.columns and not frame3.empty:
                curr_hour_utc = int(pd.to_datetime(frame3.iloc[-1]["datetime"], utc=True).hour)
            else:
                curr_hour_utc = datetime.now(timezone.utc).hour
            if US_SESSION_HOURS_UTC[0] <= curr_hour_utc <= US_SESSION_HOURS_UTC[1]:
                max_dist = max_dist * US_SESSION_MAX_SL_MULT
                min_dist = max(min_dist, min(max_dist * Decimal("0.35"), atr_dec * Decimal("0.95")))
        except Exception:
            pass
        max_dist = max(min_dist, min(max_dist, atr_sl_cap))

        if zone.side == "buy":
            if stop_candidate >= entry:
                stop_candidate = entry - min_dist
            dist = entry - stop_candidate
            if dist < min_dist:
                stop_candidate = entry - min_dist
            elif dist > max_dist:
                stop_candidate = entry - max_dist
        else:
            if stop_candidate <= entry:
                stop_candidate = entry + min_dist
            dist = stop_candidate - entry
            if dist < min_dist:
                stop_candidate = entry + min_dist
            elif dist > max_dist:
                stop_candidate = entry + max_dist

        return stop_candidate

    def _ensure_baseline(self, reference_msc: int) -> None:
        if self._bypass_daily_loss:
            if self._baseline_equity is None:
                self._baseline_equity = Decimal("500")
            return
        start_dt, next_dt, checkpoint_key = get_current_session_checkpoint(reference_msc)
        if self._baseline_date == checkpoint_key and self._baseline_equity is not None:
            return
        base_exec, base_store, uses_iso_paper = self._baseline_executor_and_store()
        assert base_store is not None and base_exec is not None
        boundary_msc = int(start_dt.timestamp() * 1000)
        is_live_base = self._executor_is_live() and not uses_iso_paper
        if not is_live_base:
            active_positions = base_store.get_positions_active_at(boundary_msc)
            if active_positions and not self._has_boundary_ticks(active_positions, start_dt):
                raise RuntimeError("No saved quote is available at or before the session boundary.")
        equity = base_exec.equity_at(boundary_msc)
        if not isinstance(equity, Decimal) or not equity.is_finite() or equity <= 0:
            raise RuntimeError("Historical baseline equity is invalid.")
        self._baseline_date = checkpoint_key
        self._baseline_equity = equity
        self._persist_state()

    def _has_boundary_ticks(self, positions: list[PaperPosition], boundary_dt: datetime) -> bool:
        tick_store = ParquetTickStore(self.settings.parquet_dir)
        start = boundary_dt - timedelta(days=7)
        for position in positions:
            frame = tick_store.load_range_sync(position.symbol, start, boundary_dt)
            if frame.empty or not (frame["time_msc"] <= int(boundary_dt.timestamp() * 1000)).any():
                return False
        return True

    def _recovery_block_reason(self) -> str | None:
        if self._enabled and not self._initialized:
            return "Engine initialization is incomplete."
        if self._enabled and not self._history_ready:
            return self._history_error or "Required warm-up history is unavailable."
        l1_rec_exec = self._l1_executor if (self._uses_isolated_l1_paper() and self._l1_executor is not None) else self.executor
        if self._enabled and not getattr(l1_rec_exec, "recovery_complete", True):
            error = getattr(l1_rec_exec, "recovery_error", None)
            return f"Paper position recovery is incomplete{': ' + error if error else '.'}"
        if self._enabled and getattr(self.market_data, "connected", True) is False:
            return "Market data recovery is incomplete."
        if self._enabled and self._last_quote is None:
            latest_q_fn = getattr(self.market_data, "get_latest_quote", None)
            if callable(latest_q_fn):
                try:
                    q_now = latest_q_fn(self.symbol)
                    if isinstance(q_now, Quote):
                        self._last_quote = q_now
                except Exception:
                    pass
        if self._enabled and self._last_quote is None:
            return "A fresh quote is required."
        if self._enabled and self._last_quote is not None:
            age_method = getattr(self.market_data, "get_quote_age_seconds", None)
            age = age_method(self._last_quote.symbol) if callable(age_method) else None
            if age is None or age > MAX_QUOTE_AGE_SECONDS:
                return "A fresh quote is required."
        return None

    def _has_new_closed_bar(self, timeframe: str, frame: pd.DataFrame) -> bool:
        if frame.empty:
            return False
        latest = pd.Timestamp(frame.iloc[-1]["datetime"])
        return self._last_closed_at.get(timeframe) != latest

    def _mark_latest(self, timeframe: str, frame: pd.DataFrame) -> None:
        if not frame.empty:
            self._last_closed_at[timeframe] = pd.Timestamp(frame.iloc[-1]["datetime"])

    def _persist_state(self) -> None:
        setup_json = None
        if self._setup is not None:
            def _encode_setup(item: _PendingSetup) -> dict[str, object]:
                return {
                    "zone": {
                        "lower": item.zone.lower,
                        "upper": item.zone.upper,
                        "side": item.zone.side,
                        "kind": item.zone.kind,
                        "formed_at": item.zone.formed_at.isoformat(),
                    },
                    "stage": item.stage,
                    "retest_at": None if item.retest_at is None else item.retest_at.isoformat(),
                    "has_ob_fvg_overlap": item.has_ob_fvg_overlap,
                    "dr_pos": item.dr_pos,
                }

            primary_dict = _encode_setup(self._setup)
            stack_items = self._setup_stack if self._setup_stack else [self._setup]
            setup_json = json.dumps(
                {
                    "symbol": self.symbol,
                    **primary_dict,
                    "stack": [_encode_setup(it) for it in stack_items],
                }
            )
        missing_date = not self._baseline_date or not str(self._baseline_date).strip()
        if self._enabled and (missing_date or self._baseline_equity is None):
            ref_msc = (
                self._last_quote.time_msc
                if self._last_quote is not None
                else int(datetime.now(timezone.utc).timestamp() * 1000)
            )
            if self._baseline_equity is not None and missing_date:
                _, _, checkpoint_key = get_current_session_checkpoint(ref_msc)
                self._baseline_date = checkpoint_key
            elif (self._is_l1_profile_enabled() and self._uses_isolated_l1_paper()) or self._bypass_daily_loss:
                if missing_date:
                    _, _, checkpoint_key = get_current_session_checkpoint(ref_msc)
                    self._baseline_date = checkpoint_key
                if self._baseline_equity is None:
                    eq_cand = None
                    try:
                        eq_exec = (
                            self._l1_executor
                            if (self._is_l1_profile_enabled() and self._uses_isolated_l1_paper() and self._l1_executor is not None)
                            else self.executor
                        )
                        eq_cand = eq_exec.current_equity()
                    except Exception:
                        eq_cand = None
                    if isinstance(eq_cand, Decimal) and eq_cand.is_finite() and eq_cand > 0:
                        self._baseline_equity = eq_cand
                    else:
                        self._baseline_equity = Decimal(str(FLOW_PAPER_INITIAL_BALANCE))
            else:
                self._enabled = False
                if not self._entry_block_reason:
                    self._entry_block_reason = "Daily baseline unavailable: historical baseline equity has not been verified."
        self.store.save_auto_state(
            PaperAutoState(
                enabled=self._enabled,
                setup_json=setup_json,
                baseline_date=self._baseline_date,
                baseline_equity=self._baseline_equity,
                strategy_mode=self._strategy_mode,
                timeframe_preset=self._timeframe_preset,
                trigger_tf=self._trigger_tf,
                setup_tf=self._setup_tf,
                macro_tf=self._macro_tf,
                displacement_mult=self._displacement_mult,
                bypass_daily_loss=self._bypass_daily_loss,
                buffer_atr_mult=self._buffer_atr_mult,
                swing_left=self._swing_left,
                max_penetration_atr=self._max_penetration_atr,
                min_wick_body_ratio=self._min_wick_body_ratio,
                eqh_tolerance_atr=self._eqh_tolerance_atr,
                l2_enabled=self._is_l2_enabled(),
                l2_timeframe_preset=self._l2_timeframe_preset,
                l2_trigger_tf=self._l2_trigger_timeframe,
                l2_setup_tf=self._l2_setup_timeframe,
                l2_macro_tf=self._l2_macro_timeframe,
                l2_buffer_atr_mult=self._l2_buffer_atr_mult,
                l2_swing_left=self._l2_swing_left,
                l2_min_penetration_atr=self._l2_min_penetration_atr,
                l2_primary_rr=self._l2_primary_rr,
                l2_min_opposing_rr=self._l2_min_opposing_rr,
                l2_max_opposing_rr=self._l2_max_opposing_rr,
                l2_min_pool_score=self._l2_min_pool_score,
                l2_allow_counter_setup=self._l2_allow_counter_setup,
                l2_live_mode=self._l2_live_mode,
                l1_live_mode=self._l1_live_mode,
                primary_rr=self._primary_rr_override,
                max_chase_atr=self._max_chase_atr_override,
                max_mss_body_atr=self._max_mss_body_atr_override,
                l1_sl_min_dist=self._l1_sl_min_dist,
                l1_sl_max_dist=self._l1_sl_max_dist,
                l1_tp_floor=self._l1_tp_floor,
                l1_tp_ceiling=self._l1_tp_ceiling,
                l1_max_sl_atr=self._l1_max_sl_atr,
                l1_max_sl_chase_atr=self._l1_max_sl_chase_atr,
                l1_ob_only=self._l1_ob_only,
                l1_align_setup=self._l1_align_setup,
                l1_london_ny_only=self._l1_london_ny_only,
                l2_sl_min_dist=self._l2_sl_min_dist,
                l2_sl_max_dist=self._l2_sl_max_dist,
                l2_tp_floor=self._l2_tp_floor,
                l2_tp_ceiling=self._l2_tp_ceiling,
                l2_max_sl_atr=self._l2_max_sl_atr,
                l2_max_sl_chase_atr=self._l2_max_sl_chase_atr,
                l2_exclude_htf_swing=self._l2_exclude_htf_swing_override,
            ),
            symbol=self.symbol,
        )

    def _restore_setup(self, value: str | None) -> None:
        if not value:
            self._setup = None
            self._setup_stack = []
            return
        try:
            data = json.loads(value)
            if data.get("symbol", self.symbol).casefold() != (
                self.symbol.casefold()
            ):
                self._setup = None
                self._setup_stack = []
                return

            def _decode_setup(d: dict[str, Any]) -> _PendingSetup:
                rz = d["zone"]
                z = SMCZone(
                    lower=float(rz["lower"]),
                    upper=float(rz["upper"]),
                    side=rz["side"],
                    kind=rz["kind"],
                    formed_at=pd.Timestamp(rz["formed_at"]),
                )
                st = d["stage"]
                if st not in ("candidate", "retest"):
                    raise ValueError("Invalid persisted setup stage.")
                rt = None if d.get("retest_at") is None else pd.Timestamp(d["retest_at"])
                return _PendingSetup(
                    zone=z,
                    stage=st,
                    retest_at=rt,
                    has_ob_fvg_overlap=bool(d.get("has_ob_fvg_overlap", False)),
                    dr_pos=float(d.get("dr_pos", 0.5)),
                )

            primary = _decode_setup(data)
            raw_stack = data.get("stack")
            if isinstance(raw_stack, list) and raw_stack:
                self._setup_stack = [_decode_setup(item) for item in raw_stack[:L1_POI_STACK_SIZE]]
            else:
                self._setup_stack = [primary]
            allowed_kinds = self._allowed_l1_zone_kinds()
            if allowed_kinds is not None:
                self._setup_stack = [it for it in self._setup_stack if it.zone.kind in allowed_kinds]
            self._sync_primary_setup()
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            self._setup = None
            self._setup_stack = []


class SMCAutoManager:

    def __init__(
        self,
        store: PaperStore,
        market_data: MT5MarketDataService,
        settings: Settings,
        executor: AutoPaperExecutor,
        active_symbols: list[str] | None = None,
        l1_executor: AutoPaperExecutor | None = None,
        l1_store: PaperStore | None = None,
        l1_executors_by_symbol: dict[str, AutoPaperExecutor] | None = None,
        l1_stores_by_symbol: dict[str, PaperStore] | None = None,
        l2_executor: AutoPaperExecutor | None = None,
        l2_store: PaperStore | None = None,
        l2_executors_by_symbol: dict[str, AutoPaperExecutor] | None = None,
        l2_stores_by_symbol: dict[str, PaperStore] | None = None,
        experimental_flows: Any | None = None,
        boss_flow: Any | None = None,
    ) -> None:
        self.store = store
        self.market_data = market_data
        self.settings = settings
        self.executor = executor
        self.l1_executor = l1_executor
        self.l1_store = l1_store
        self.l1_executors_by_symbol = {k.strip().casefold(): v for k, v in (l1_executors_by_symbol or {}).items()}
        self.l1_stores_by_symbol = {k.strip().casefold(): v for k, v in (l1_stores_by_symbol or {}).items()}
        self.l2_executor = l2_executor
        self.l2_store = l2_store
        self.l2_executors_by_symbol = {k.strip().casefold(): v for k, v in (l2_executors_by_symbol or {}).items()}
        self.l2_stores_by_symbol = {k.strip().casefold(): v for k, v in (l2_stores_by_symbol or {}).items()}
        self.experimental_flows = experimental_flows
        self.boss_flow = boss_flow
        self.active_symbols = active_symbols or list(LIVE_SYMBOLS)
        self.engines: dict[str, SMCAutoEngine] = {}
        for sym in self.active_symbols:
            key = sym.strip()
            sym_l1_exec = (
                self.l1_executors_by_symbol.get(key.casefold())
                if self.l1_executors_by_symbol
                else l1_executor
            )
            sym_l1_store = (
                self.l1_stores_by_symbol.get(key.casefold())
                if self.l1_stores_by_symbol
                else l1_store
            )
            sym_l2_exec = (
                self.l2_executors_by_symbol.get(key.casefold())
                if self.l2_executors_by_symbol
                else l2_executor
            )
            sym_l2_store = (
                self.l2_stores_by_symbol.get(key.casefold())
                if self.l2_stores_by_symbol
                else l2_store
            )
            self.engines[key.casefold()] = SMCAutoEngine(
                store, market_data, settings, executor, symbol=key,
                l1_executor=sym_l1_exec, l1_store=sym_l1_store,
                l2_executor=sym_l2_exec, l2_store=sym_l2_store,
                experimental_flows=experimental_flows,
                boss_flow=boss_flow,
            )

    def set_live_blocked_reason(self, reason: str | None) -> None:
        for eng in self.engines.values():
            eng._live_blocked_reason = reason

    @property
    def _history_tasks(self) -> dict[str, asyncio.Task[None]]:
        combined: dict[str, asyncio.Task[None]] = {}
        for eng in self.engines.values():
            combined.update(eng._history_tasks)
        return combined

    def get_engine(self, symbol: str) -> SMCAutoEngine | None:
        key = symbol.strip().casefold()
        if key in self.engines:
            return self.engines[key]
        for sym_key, eng in self.engines.items():
            if sym_key in key or key in sym_key:
                return eng
        return None

    def initialize(self) -> None:
        for engine in self.engines.values():
            engine.initialize()

    def schedule_history_warmup(self, symbol: str | None = None) -> None:
        if symbol:
            engine = self.get_engine(symbol)
            if engine:
                engine.schedule_history_warmup(symbol)
        else:
            for eng in self.engines.values():
                eng.schedule_history_warmup(eng.symbol)

    def heal_ohlcv_and_warmup(self, symbol: str | None = None) -> dict[str, bool]:
        out: dict[str, bool] = {}
        if symbol:
            engine = self.get_engine(symbol)
            if engine is not None:
                out[engine.symbol] = engine.heal_ohlcv_and_warmup()
            return out
        for eng in self.engines.values():
            out[eng.symbol] = eng.heal_ohlcv_and_warmup()
        return out

    def _flow_delegated_to_unified(self, symbol: str, slot: int) -> bool:
        if self.experimental_flows is None:
            return False
        runners = getattr(self.experimental_flows, "runners", None)
        if not isinstance(runners, dict):
            return False
        fid = core_slot_flow_id(symbol, slot).upper()
        return fid in runners

    def process_tick(self, quote: Quote) -> None:
        key = quote.symbol.strip().casefold()
        engine = self.engines.get(key)
        if engine is not None:
            engine.process_tick(quote)

    def on_symbol_changed(self, symbol: str) -> None:
        engine = self.get_engine(symbol)
        if engine is not None:
            engine.on_symbol_changed(symbol)

    def status(self, symbol: str | None = None) -> Any:
        sym = symbol or getattr(self.executor, "selected_symbol", "BTCUSDc")
        engine = self.get_engine(sym)
        return engine.status() if engine else None

    def set_enabled(self, enabled: bool, symbol: str | None = None) -> Any:
        if symbol:
            engine = self.get_engine(symbol)
            return engine.set_enabled(enabled) if engine else None
        res = None
        for eng in self.engines.values():
            res = eng.set_enabled(enabled)
        return res

    def pause(self, symbol: str | None = None) -> Any:
        if symbol:
            engine = self.get_engine(symbol)
            return engine.pause() if engine else None
        res = None
        for eng in self.engines.values():
            res = eng.pause()
        return res

    def resume(self, symbol: str | None = None) -> Any:
        if symbol:
            engine = self.get_engine(symbol)
            return engine.resume() if engine else None
        res = None
        for eng in self.engines.values():
            res = eng.resume()
        return res

    def set_strategy_mode(self, mode: AutoStrategyMode, symbol: str | None = None) -> Any:
        sym = symbol or getattr(self.executor, "selected_symbol", "BTCUSDc")
        engine = self.get_engine(sym)
        return engine.set_strategy_mode(mode) if engine else None

    def set_custom_timeframes(
        self,
        trigger_tf: str,
        setup_tf: str,
        macro_tf: str,
        preset: str | None = None,
        displacement_mult: float | None = None,
        buffer_atr_mult: float | None = None,
        swing_left: int | None = None,
        max_penetration_atr: float | None = None,
        min_wick_body_ratio: float | None = None,
        eqh_tolerance_atr: float | None = None,
        primary_rr: float | None = None,
        max_chase_atr: float | None = None,
        max_mss_body_atr: float | None = None,
        symbol: str | None = None,
        **kwargs: Any,
    ) -> Any:
        sym = symbol or getattr(self.executor, "selected_symbol", "BTCUSDc")
        engine = self.get_engine(sym)
        return engine.set_custom_timeframes(
            trigger_tf=trigger_tf,
            setup_tf=setup_tf,
            macro_tf=macro_tf,
            preset=preset,
            displacement_mult=displacement_mult,
            buffer_atr_mult=buffer_atr_mult,
            swing_left=swing_left,
            max_penetration_atr=max_penetration_atr,
            min_wick_body_ratio=min_wick_body_ratio,
            eqh_tolerance_atr=eqh_tolerance_atr,
            primary_rr=primary_rr,
            max_chase_atr=max_chase_atr,
            max_mss_body_atr=max_mss_body_atr,
            **kwargs,
        ) if engine else None

    def set_displacement_mult(self, mult: float, symbol: str | None = None) -> Any:
        sym = symbol or getattr(self.executor, "selected_symbol", "BTCUSDc")
        engine = self.get_engine(sym)
        return engine.set_displacement_mult(mult) if engine else None

    def set_buffer_atr_mult(self, mult: float, symbol: str | None = None) -> Any:
        sym = symbol or getattr(self.executor, "selected_symbol", "BTCUSDc")
        engine = self.get_engine(sym)
        return engine.set_buffer_atr_mult(mult) if engine else None

    def set_swing_left(self, left: int, symbol: str | None = None) -> Any:
        sym = symbol or getattr(self.executor, "selected_symbol", "BTCUSDc")
        engine = self.get_engine(sym)
        return engine.set_swing_left(left) if engine else None

    def set_timeframe_preset(self, preset: str, symbol: str | None = None) -> Any:
        sym = symbol or getattr(self.executor, "selected_symbol", "BTCUSDc")
        engine = self.get_engine(sym)
        return engine.set_timeframe_preset(preset) if engine else None

    def set_l1_config(self, symbol: str | None = None, **kwargs: Any) -> Any:
        sym = symbol or getattr(self.executor, "selected_symbol", "BTCUSDc")
        engine = self.get_engine(sym)
        return engine.set_l1_config(**kwargs) if engine else None

    def set_l2_config(self, symbol: str | None = None, **kwargs: Any) -> Any:
        sym = symbol or getattr(self.executor, "selected_symbol", "BTCUSDc")
        engine = self.get_engine(sym)
        return engine.set_l2_config(**kwargs) if engine else None

    def set_bypass_daily_loss(self, bypass: bool, reset_capital: bool = False, symbol: str | None = None) -> Any:
        if symbol:
            engine = self.get_engine(symbol)
            return engine.set_bypass_daily_loss(bypass, reset_capital=reset_capital) if engine else None
        res = None
        for eng in self.engines.values():
            res = eng.set_bypass_daily_loss(bypass, reset_capital=reset_capital)
        return res

    def sync_from_db_if_changed(self) -> None:
        for engine in self.engines.values():
            if engine is not None:
                engine.sync_from_db_if_changed()

