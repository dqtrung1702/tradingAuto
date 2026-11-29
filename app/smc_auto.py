from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
import json
import logging
import math
from typing import Literal, Protocol
from zoneinfo import ZoneInfo

import pandas as pd

logger = logging.getLogger(__name__)

from .config import Settings
from . import liquidity_context
from . import tuning_journal
from .indicators import atr, resample_ticks
from .liquidity import build_pools_for_frame
from .market_data import HistoryUnavailableError, MT5MarketDataService
from .models import LiquidityPool, Zone
from .paper_store import PaperAutoState, PaperScalpCycle, PaperStore
from .paper_trading import PaperPosition, Quote, Side, entry_price
from .parquet_store import ParquetTickStore, downsample_per_second_extremes
from .ohlcv_store import ParquetOHLCVStore
from .smc_risk import check_consecutive_losses, daily_loss_reached, get_current_session_checkpoint
from .smc_data_quality import filter_strategy_bars, _TIMEFRAME_MIN_CLEAN
from .smc_strategy import (
    Bias,
    EnrichedPOI,
    SMCZone,
    check_smart_antitrap_shield,
    confirmed_swings,
    determine_h1_bias,
    determine_h4_bias,
    determine_structure_bias,
    find_fvgs,
    find_institutional_pois,
    find_order_blocks,
    has_mss_displacement,
    check_sfp_sweep_trigger,
    find_standalone_sfp_sweep,
)


AutoStrategyMode = Literal["smc", "scalp_9m_3m"]

HCM = ZoneInfo("Asia/Ho_Chi_Minh")
DAILY_LOSS_FRACTION = Decimal("0.08")
MAX_CONCURRENT_AUTO_POSITIONS = 5
MAX_QUOTE_AGE_SECONDS = 5.0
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

TIMEFRAME_PRESETS: dict[str, dict[str, str]] = {
    "3m_9m_1h": {
        "label": "3m - 9m - 1h (Medium Scalp - Mặc định)",
        "trigger": "3min",
        "setup": "9min",
        "macro": "1h",
    },
    "1m_5m_15m": {
        "label": "1m - 5m - 15m (Fast Scalp)",
        "trigger": "1min",
        "setup": "5min",
        "macro": "15min",
    },
    "5m_15m_1h": {
        "label": "5m - 15m - 1h (Smart Scalp)",
        "trigger": "5min",
        "setup": "15min",
        "macro": "1h",
    },
    "5m_15m_4h": {
        "label": "5m - 15m - 4h (Standard Intraday)",
        "trigger": "5min",
        "setup": "15min",
        "macro": "4h",
    },
    "9m_20m_4h": {
        "label": "9m - 20m - 4h (Swing Scalp)",
        "trigger": "9min",
        "setup": "20min",
        "macro": "4h",
    },
    "9m_45m_3h": {
        "label": "9m - 45m - 3h (Fast Intraday)",
        "trigger": "9min",
        "setup": "45min",
        "macro": "3h",
    },
    "15m_1h_4h": {
        "label": "15m - 1h - 4h (Swing Trend)",
        "trigger": "15min",
        "setup": "1h",
        "macro": "4h",
    },
    "custom": {
        "label": "Tùy chỉnh (Custom)",
        "trigger": "3min",
        "setup": "9min",
        "macro": "1h",
    },
}

HIGH_CONVICTION_L2_SCORE = 3.4
L1_POI_STACK_SIZE = 3
L1_DISCOUNT_PULLBACK_CAP = 0.55


def is_forex_l2_only_symbol(symbol: str) -> bool:
    """Nhóm tiền tệ liên ngân hàng (EURUSD, USDJPY, EURJPY...) chuyên biệt Luồng 2 Sniper (tắt Luồng 1 chống bẫy cấu trúc FX)."""
    s = symbol.strip().upper()
    return bool(s) and not any(k in s for k in ("BTC", "ETH", "SOL", "BNB", "XRP", "XAU", "XAG", "GOLD", "SILVER"))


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
    max_penetration_atr: float = 1.0
    min_wick_body_ratio: float = 1.2
    eqh_tolerance_atr: float = 0.12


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

    def open_scalp_cycle_with_risk(
        self, symbol: str, side: Side, stop_loss: Decimal, frozen_atr: Decimal
    ) -> tuple[PaperScalpCycle, PaperPosition]: ...

    def preview_scalp_cycle_add_with_risk(
        self, cycle_id: str
    ) -> tuple[Decimal, Decimal]: ...

    def add_scalp_cycle_position_with_risk(
        self, cycle_id: str, take_profit: Decimal
    ) -> PaperPosition: ...

    def scalp_cycle_take_profit(
        self, cycle_id: str, average_entry: Decimal
    ) -> Decimal: ...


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
    ) -> None:
        self.store = store
        self.market_data = market_data
        self.settings = settings
        self.executor = executor
        self.symbol = (symbol or getattr(executor, "selected_symbol", "BTCUSDc")).strip()
        self._ticks = pd.DataFrame()
        self._last_resample_time_msc: int | None = None
        self._frames: dict[str, pd.DataFrame] = {}
        self._last_closed_at: dict[str, pd.Timestamp] = {}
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
        self._strategy_mode: AutoStrategyMode = "smc"
        self._displacement_mult: float = 0.5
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
            "cycles": 0,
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
        self._ready_scalp_action: tuple[Bias, Decimal, Decimal] | None = None
        self._observed_cycle_id: str | None = None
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

    @property
    def _trigger_tf(self) -> str:
        return self._trigger_timeframe

    @property
    def _setup_tf(self) -> str:
        return self._setup_timeframe

    @property
    def _macro_tf(self) -> str:
        return self._macro_timeframe

    def initialize(self) -> None:
        auto_state = self.store.get_auto_state(self.symbol)
        self._enabled = auto_state.enabled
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
        active_cycle = self.store.get_active_scalp_cycle()
        if (
            active_cycle is not None
            and active_cycle.symbol.strip().casefold() == self.symbol.strip().casefold()
        ):
            self._observed_cycle_id = active_cycle.cycle_id
        else:
            self._observed_cycle_id = None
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

    def process_tick(self, quote: Quote) -> None:
        if not self._initialized:
            self.initialize()
        if quote.symbol.casefold() != self.symbol.casefold():
            return

        self._last_quote = quote
        self._entry_block_reason = None
        self._ready_to_open = None
        self._ready_scalp_action = None
        self._sync_cycle_transition()

        now_msc = quote.time_msc
        last_sync = getattr(self, "_last_db_sync_msc", 0)
        if now_msc - last_sync >= 5000:
            self._last_db_sync_msc = now_msc
            self.sync_from_db_if_changed()

        self._append_tick(quote)
        should_refresh = self._should_refresh_frames(quote.time_msc)
        if should_refresh:
            self._flush_tick_buffer()
            self._refresh_frames()
            self._last_resample_time_msc = quote.time_msc
            self._process_closed_frames(quote)
        elif self._bias is None:
            self._process_closed_frames(quote)

        if self._enabled and not self._paused:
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
            # Engine này vốn đã được gán cho chính symbol này, không reset state của bot
            return
        self._setup = None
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
            try:
                reference = (
                    self._last_quote.time_msc
                    if self._last_quote is not None
                    else int(datetime.now(timezone.utc).timestamp() * 1000)
                )
                self._ensure_baseline(reference)
                self._enabled = True
                self._entry_block_reason = self._recovery_block_reason()
            except Exception as exc:
                self._enabled = False
                self._entry_block_reason = f"Daily baseline unavailable: {exc}"
        else:
            self._enabled = False
            self._paused = False
            self._setup = None
            self._ready_to_open = None
            self._entry_block_reason = None
        self._persist_state()
        return self.status()

    def set_strategy_mode(self, mode: AutoStrategyMode) -> AutoTradingStatus:
        if mode not in ("smc", "scalp_9m_3m"):
            raise ValueError(f"Unsupported auto strategy mode: {mode!r}.")
        active_cycle = self.store.get_active_scalp_cycle()
        if (
            mode != self._strategy_mode
            and active_cycle is not None
            and active_cycle.symbol.strip().casefold() == self.symbol.strip().casefold()
        ):
            raise ValueError(f"Cannot change strategy mode while an active scalp cycle is open for {self.symbol}.")
        if mode == self._strategy_mode:
            return self.status()
        self._strategy_mode = mode
        self._setup = None
        self._ready_to_open = None
        self._ready_scalp_action = None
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
    ) -> AutoTradingStatus:
        extra_changed = False
        if displacement_mult is not None:
            if displacement_mult <= 0 or not math.isfinite(displacement_mult):
                raise ValueError("Displacement ATR multiplier phải là số dương lớn hơn 0.")
            new_disp = round(float(displacement_mult), 2)
            if new_disp != self._displacement_mult:
                self._displacement_mult = new_disp
                extra_changed = True

        if buffer_atr_mult is not None:
            if buffer_atr_mult <= 0 or not math.isfinite(buffer_atr_mult):
                raise ValueError("Buffer ATR multiplier phải là số dương lớn hơn 0.")
            new_buf = round(float(buffer_atr_mult), 2)
            if new_buf != self._buffer_atr_mult:
                self._buffer_atr_mult = new_buf
                extra_changed = True

        if swing_left is not None:
            if int(swing_left) < 1:
                raise ValueError("Swing Left phải là số nguyên >= 1.")
            new_swing = int(swing_left)
            if new_swing != self._swing_left:
                self._swing_left = new_swing
                extra_changed = True

        if max_penetration_atr is not None:
            if max_penetration_atr <= 0 or not math.isfinite(max_penetration_atr):
                raise ValueError("Max Penetration ATR multiplier phải là số dương lớn hơn 0.")
            new_pen = round(float(max_penetration_atr), 2)
            if new_pen != self._max_penetration_atr:
                self._max_penetration_atr = new_pen
                extra_changed = True

        if min_wick_body_ratio is not None:
            if min_wick_body_ratio <= 0 or not math.isfinite(min_wick_body_ratio):
                raise ValueError("Min Wick/Body Ratio phải là số dương lớn hơn 0.")
            new_wick = round(float(min_wick_body_ratio), 2)
            if new_wick != self._min_wick_body_ratio:
                self._min_wick_body_ratio = new_wick
                extra_changed = True

        if eqh_tolerance_atr is not None:
            if eqh_tolerance_atr <= 0 or not math.isfinite(eqh_tolerance_atr):
                raise ValueError("EQH Tolerance ATR phải là số dương lớn hơn 0.")
            new_eqh = round(float(eqh_tolerance_atr), 3)
            if new_eqh != self._eqh_tolerance_atr:
                self._eqh_tolerance_atr = new_eqh
                extra_changed = True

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
        active_cycle = self.store.get_active_scalp_cycle()
        if (
            changed
            and active_cycle is not None
            and active_cycle.symbol.strip().casefold() == self.symbol.strip().casefold()
        ):
            raise ValueError(
                f"Không thể đổi khung thời gian khi đang có chu kỳ Scalp Cycle hoạt động ({self.symbol})."
            )
        open_positions = [
            p for p in self.store.get_open_positions()
            if p.symbol.strip().casefold() == self.symbol.strip().casefold()
        ]
        if changed and any(
            self.store.get_position_origin(p.position_id) in ("auto_smc", "auto_scalp")
            for p in open_positions
        ):
            raise ValueError(
                f"Không thể đổi khung thời gian khi đang có vị thế Auto mở ({self.symbol})."
            )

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
        self._ready_scalp_action = None
        self._entry_block_reason = None
        self._last_closed_at.clear()
        self._persist_state()

        symbol = self.symbol
        logger.info(
            "Đang đổi bộ Timeframe cho %s: Trigger=%s, Setup=%s, Macro=%s (Disp=%.2fx)",
            symbol, trigger_tf, setup_tf, macro_tf, self._displacement_mult,
        )

        # 1. Nạp nến OHLCV từ MT5 hoặc cache ParquetOHLCVStore cho các timeframe mới
        self._sync_rates_from_mt5_or_store(symbol)

        # 2. Với các khung còn thiếu (ví dụ 9m hoặc 45m tự resample), resample từ ticks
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

    def sync_from_db_if_changed(self) -> bool:
        """Kiểm tra SQLite DB và tự động nạp các tham số mới nếu có thay đổi từ script hoặc công cụ ngoài."""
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

            params_changed = (
                new_disp != self._displacement_mult
                or new_buf != self._buffer_atr_mult
                or new_swing != self._swing_left
                or new_pen != self._max_penetration_atr
                or new_wick != self._min_wick_body_ratio
                or new_eqh != self._eqh_tolerance_atr
            )
            tf_changed = (
                new_trig != self._trigger_timeframe
                or new_setup != self._setup_timeframe
                or new_macro != self._macro_timeframe
            )

            if not params_changed and not tf_changed:
                return False

            open_positions = [
                p for p in self.store.get_open_positions()
                if p.symbol.strip().casefold() == self.symbol.strip().casefold()
            ]
            has_auto_pos = any(
                self.store.get_position_origin(p.position_id) in ("auto_smc", "auto_scalp")
                for p in open_positions
            )

            if has_auto_pos and tf_changed:
                if params_changed:
                    self._displacement_mult = new_disp
                    self._buffer_atr_mult = new_buf
                    self._swing_left = new_swing
                    self._max_penetration_atr = new_pen
                    self._min_wick_body_ratio = new_wick
                    self._eqh_tolerance_atr = new_eqh
                    logger.info(
                        "[%s] Tự động hot-reload tham số từ DB (giữ nguyên TF vì có vị thế mở): Disp=%.2fx, SL_Buffer=%.2fx, Swing=%d, Pen=%.2fx, Wick=%.2fx, EQH=%.3fx",
                        self.symbol, new_disp, new_buf, new_swing, new_pen, new_wick, new_eqh,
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
            )
            logger.info(
                "[%s] Tự động hot-reload cấu hình mới từ DB vào Live Engine: %s/%s/%s, Disp=%.2fx, SL_Buffer=%.2fx, Swing=%d, Pen=%.2fx, Wick=%.2fx, EQH=%.3fx",
                self.symbol, new_trig, new_setup, new_macro, new_disp, new_buf, new_swing, new_pen, new_wick, new_eqh,
            )
            return True
        except Exception as exc:
            logger.debug("[%s] Không thể tự động đồng bộ từ DB: %s", self.symbol, exc)
            return False

    def _is_forex_l2_only_symbol(self) -> bool:
        return is_forex_l2_only_symbol(self.symbol)

    def _sync_primary_setup(self) -> None:
        """Đồng bộ self._setup trỏ vào vùng ưu tiên nhất trong _setup_stack (ưu tiên đang retest + OB+FVG + Discount sâu)."""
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
        if self._baseline_equity is not None:
            loss_limit = self._baseline_equity * DAILY_LOSS_FRACTION
            try:
                day_pnl = self.executor.current_equity() - self._baseline_equity
            except Exception:
                pass

        if self._bypass_daily_loss and self._entry_block_reason and "daily loss" in self._entry_block_reason.casefold():
            self._entry_block_reason = None
        reason = self._entry_block_reason or self._recovery_block_reason()
        if self._bypass_daily_loss and reason and "daily loss" in reason.casefold():
            reason = None
        if not self._enabled:
            mode: Literal["off", "running", "paused", "blocked"] = (
                "blocked" if reason else "off"
            )
        elif self._paused:
            mode = "paused"
        elif reason:
            mode = "blocked"
        else:
            mode = "running"
        history_status = self._current_history_status()

        sym_up = self.symbol.strip().upper()
        atr_dec = 2 if ("BTC" in sym_up or "XAU" in sym_up or "GOLD" in sym_up) else (3 if "JPY" in sym_up else 5)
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
        if self._is_forex_l2_only_symbol():
            poi_status = "Chuyên biệt Luồng 2 (Tắt L1 chống nhiễu FX)"
        elif self._setup is not None:
            zone = self._setup.zone
            extra_stack = max(0, len(self._setup_stack) - 1)
            stack_tag = f" (+{extra_stack} POI tầng sâu)" if extra_stack > 0 else ""
            overlap_tag = " [OB+FVG]" if getattr(self._setup, "has_ob_fvg_overlap", False) else ""
            poi_status = f"{self._setup.stage.upper()}: {zone.kind.upper()}{overlap_tag} [{zone.lower:.{atr_dec}f} - {zone.upper:.{atr_dec}f}]{stack_tag}"
        else:
            poi_status = "idle (Chưa có Fresh OB/FVG)"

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
            cycle_snapshot=self._cycle_snapshot(),
            fills_per_hour=self._rolling_fill_count(),
            cycles_per_hour=self._rolling_cycle_count(),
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
            max_penetration_atr=self._max_penetration_atr,
            min_wick_body_ratio=self._min_wick_body_ratio,
            eqh_tolerance_atr=self._eqh_tolerance_atr,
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
            # 1. Ưu tiên đồng bộ nến OHLCV trực tiếp từ MT5 trước (nếu có kết nối MT5)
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
        row = {
            "time_msc": quote.time_msc,
            "symbol": quote.symbol,
            "bid": float(quote.bid),
            "ask": float(quote.ask),
            "last": 0.0,
            "volume": 0.0,
            "volume_real": 0.0,
            "datetime": pd.to_datetime(quote.time_msc, unit="ms", utc=True),
        }
        self._tick_buffer.append(row)
        if len(self._tick_buffer) >= 200:
            self._flush_tick_buffer()

    def _flush_tick_buffer(self) -> None:
        if not self._tick_buffer:
            return
        new_df = pd.DataFrame(self._tick_buffer)
        self._tick_buffer.clear()
        if self._ticks.empty:
            self._ticks = new_df
        else:
            self._ticks = pd.concat([self._ticks, new_df], ignore_index=True)
        if len(self._ticks) > 100_000:
            self._ticks = self._ticks.tail(100_000).reset_index(drop=True)

    @property
    def _active_timeframes(self) -> set[str]:
        return {self._trigger_tf, self._setup_tf, self._macro_tf, "1h", "4h"}

    def _sync_rates_from_mt5_or_store(self, symbol: str) -> bool:
        """Đồng bộ OHLCV cho active timeframes. Ưu tiên nạp từ ParquetOHLCVStore cục bộ cực nhanh (<2ms),
        nếu thiếu mới gọi MT5 fetch_rates_sync để bổ sung."""
        active = self._active_timeframes
        ohlcv_store = ParquetOHLCVStore(self.settings.ohlcv_dir)
        fetch_sync = getattr(self.market_data, "fetch_rates_sync", None)
        synced_count = 0

        for tf in active:
            frame = pd.DataFrame()
            try:
                frame = ohlcv_store.load_frame(tf, symbol)
            except Exception:
                frame = pd.DataFrame()

            # Kiểm tra cache có đủ >= 50 nến VÀ còn tươi (không trễ quá 2 chu kỳ nến so với hiện tại)
            is_fresh_cache = False
            if frame is not None and not frame.empty and len(frame) >= 50 and "datetime" in frame.columns:
                try:
                    last_bar_utc = pd.to_datetime(frame["datetime"].iloc[-1], utc=True)
                    tf_delta = TIMEFRAMES.get(tf, pd.Timedelta(hours=1))
                    if (pd.Timestamp.now(tz="UTC") - last_bar_utc) <= tf_delta * 2:
                        is_fresh_cache = True
                except Exception:
                    is_fresh_cache = False

            if is_fresh_cache:
                self._frames[tf] = frame.tail(300).reset_index(drop=True)
                synced_count += 1
                continue

            # Nếu cache thiếu nến hoặc đã cũ (bị hở gap), kéo bổ sung 200 nến mới nhất trực tiếp từ MT5
            if callable(fetch_sync):
                try:
                    fetched = fetch_sync(symbol, tf, count=200)
                    if isinstance(fetched, pd.DataFrame) and not fetched.empty:
                        if frame is not None and not frame.empty:
                            combined = pd.concat([frame, fetched], ignore_index=True)
                            combined["datetime"] = pd.to_datetime(combined["datetime"], utc=True)
                            combined = combined.drop_duplicates(subset=["datetime"], keep="last")
                            combined = combined.sort_values("datetime").reset_index(drop=True)
                            frame = combined
                        else:
                            fetched = fetched.copy()
                            fetched["datetime"] = pd.to_datetime(fetched["datetime"], utc=True)
                            frame = fetched.sort_values("datetime").reset_index(drop=True)
                        ohlcv_store.save_frame(tf, symbol, frame)
                except Exception as exc:
                    logger.debug("Không thể fetch rates %s cho %s từ MT5: %s", tf, symbol, exc)

            if frame is not None and not frame.empty:
                self._frames[tf] = frame.tail(300).reset_index(drop=True)
                synced_count += 1

        self._rates_synced = (synced_count == len(active))
        return self._rates_synced

    def _refresh_frames(self) -> None:
        self._flush_tick_buffer()
        if self._ticks.empty:
            return
        active = self._active_timeframes
        recent_ticks = self._ticks.tail(20_000) if len(self._ticks) > 20_000 else self._ticks
        for timeframe in active:
            resampled = resample_ticks(recent_ticks, timeframe)
            if resampled.empty:
                continue
            existing = self._frames.get(timeframe)
            if self._rates_synced and existing is not None and not existing.empty and "datetime" in existing.columns and "datetime" in resampled.columns:
                combined = pd.concat([existing, resampled], ignore_index=True)
                combined = combined.drop_duplicates(subset=["datetime"], keep="last")
                combined = combined.sort_values("datetime").reset_index(drop=True)
                self._frames[timeframe] = combined.tail(300).reset_index(drop=True)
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
        macro_tf = self._macro_tf if self._macro_tf in self._frames and not self._frames[self._macro_tf].empty else ("1h" if "1h" in self._frames and not self._frames["1h"].empty else "4h")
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

    def _determine_frame_bias(self, frame: pd.DataFrame) -> Bias | None:
        if frame.empty:
            return None
        # 1. Thử xác định xu hướng qua cấu trúc Swing HH/HL hoặc LH/LL chuẩn SMC
        bias = determine_structure_bias(frame, left=self._swing_left)
        if bias is not None:
            return bias
        # 2. Nếu cấu trúc swing đang sideway / lưỡng lự (HH+LL hoặc LH+HL), xác định qua động lượng EMA(20, 50)
        if len(frame) >= 20:
            ema20 = frame["close"].ewm(span=20).mean().iloc[-1]
            ema50 = frame["close"].ewm(span=50).mean().iloc[-1]
            last_c = float(frame["close"].iloc[-1])
            if last_c < ema50 and ema20 < ema50:
                return "sell"
            if last_c > ema50 and ema20 > ema50:
                return "buy"
        return None

    def _determine_macro_bias(self, frame: pd.DataFrame, timeframe: str) -> Bias | None:
        # 1. Kiểm tra qua bộ nhận diện chuyên biệt theo timeframe
        if timeframe == "1h":
            bias = determine_h1_bias(frame, left=self._swing_left)
            if bias is not None:
                return bias
            h4_frame = self._frames.get("4h", frame)
            bias = determine_h4_bias(h4_frame, left=self._swing_left)
            if bias is not None:
                return bias
        elif timeframe == "4h":
            bias = determine_h4_bias(frame, left=self._swing_left)
            if bias is not None:
                return bias
        else:
            bias = determine_structure_bias(frame, left=self._swing_left)
            if bias is not None:
                return bias

        # 2. Xác định qua Swing / EMA của khung hiện tại nếu chưa rõ
        bias = self._determine_frame_bias(frame)
        if bias is not None:
            return bias

        # 3. Fallback sang các khung lớn khác nếu khung Macro chọn bị thiếu dữ liệu / sideway
        fallbacks = ["1h", "4h", "1d"]
        for fb_tf in fallbacks:
            if fb_tf != timeframe:
                fb_frame = self._frames.get(fb_tf)
                if fb_frame is not None and not fb_frame.empty:
                    if fb_tf == "1h":
                        fb_bias = determine_h1_bias(fb_frame, left=self._swing_left)
                    elif fb_tf == "4h":
                        fb_bias = determine_h4_bias(fb_frame, left=self._swing_left)
                    else:
                        fb_bias = determine_structure_bias(fb_frame, left=self._swing_left)
                    if fb_bias is None:
                        fb_bias = self._determine_frame_bias(fb_frame)
                    if fb_bias is not None:
                        return fb_bias

        return None

    def _determine_local_bias(self, frame: pd.DataFrame) -> Bias | None:
        if frame.empty:
            return None
        bias = determine_structure_bias(frame, left=self._swing_left)
        if bias is not None:
            return bias
        bias = self._determine_frame_bias(frame)
        if bias is not None:
            return bias
        return None

    def _warm_up_closed_frames(self, now_msc: int) -> None:
        if not self._frames:
            return
        raw_closed = {
            timeframe: self._closed_frame(timeframe, now_msc)
            for timeframe in TIMEFRAMES
        }
        macro_tf = self._macro_tf if self._macro_tf in raw_closed and not raw_closed[self._macro_tf].empty else ("1h" if "1h" in raw_closed and not raw_closed["1h"].empty else "4h")
        trigger_tf = self._trigger_tf
        setup_tf = self._setup_tf
        quality_timeframes = [tf for tf in (trigger_tf, setup_tf, macro_tf) if tf in raw_closed]
        quality = {
            timeframe: filter_strategy_bars(raw_closed[timeframe], timeframe)
            for timeframe in quality_timeframes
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
        # Phương án 1 (SMC Chuẩn): Macro TF quyết định xu hướng chính, Setup TF tìm vùng thuận trend
        if self._bias is None:
            self._bias = self._local_bias
        if self._bias is None and self._setup is not None:
            self._bias = self._setup.zone.side
        if self._strategy_mode == "scalp_9m_3m":
            self._bias = self._local_bias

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
            if self._strategy_mode == "scalp_9m_3m":
                self._advance_scalp_setup(frame_setup)
            else:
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
        raw_closed = {
            timeframe: self._closed_frame(timeframe, quote.time_msc)
            for timeframe in TIMEFRAMES
        }
        macro_tf = (
            self._macro_tf
            if self._macro_tf in raw_closed and not raw_closed[self._macro_tf].empty
            else ("1h" if "1h" in raw_closed and not raw_closed["1h"].empty else "4h")
        )
        quality_timeframes = [
            tf for tf in (self._trigger_tf, self._setup_tf, macro_tf)
            if tf in raw_closed
        ]
        quality = {
            timeframe: filter_strategy_bars(raw_closed[timeframe], timeframe)
            for timeframe in quality_timeframes
        }
        self._quality_results = quality
        closed = {**raw_closed, **{key: result.frame for key, result in quality.items()}}
        for timeframe, frame in closed.items():
            self._frames[timeframe] = frame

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

        new_bar = (
            raw_latest.get(self._trigger_tf) is not None
            and self._last_closed_at.get(self._trigger_tf) != raw_latest.get(self._trigger_tf)
        )
        latest_trigger = raw_latest.get(self._trigger_tf)
        if not all(result.ready for result in quality.values()):
            if new_bar:
                reasons = [
                    f"{timeframe}: {result.reason}"
                    for timeframe, result in quality.items()
                    if not result.ready
                ]
                latest_is_outlier = any(
                    raw_latest.get(timeframe) is not None
                    and raw_latest.get(timeframe) in result.flagged_timestamps
                    for timeframe, result in quality.items()
                )
                self._record_gate(
                    "outlier" if latest_is_outlier else "data_quality",
                    (
                        "The latest closed strategy bar is a discontinuity and was excluded."
                        if latest_is_outlier else "; ".join(reasons)
                    ),
                    latest_trigger,
                    {
                        "readiness": {key: result.ready for key, result in quality.items()},
                        "clean_bars": {key: len(result.frame) for key, result in quality.items()},
                        "flagged_bars": {
                            key: [stamp.isoformat() for stamp in result.flagged_timestamps]
                            for key, result in quality.items()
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
            for timeframe, result in quality.items()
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
            if self._strategy_mode == "smc":
                effective_bias = (
                    new_macro_bias if new_macro_bias is not None else self._local_bias
                )
                if effective_bias is not None and effective_bias != self._bias:
                    self._bias = effective_bias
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
                if self._strategy_mode == "smc":
                    self._local_bias = self._determine_local_bias(prefix)
                    effective_bias = (
                        self._advisory_h1_bias
                        if self._advisory_h1_bias is not None
                        else self._local_bias
                    )
                    if effective_bias is None and self._setup is not None:
                        effective_bias = self._setup.zone.side
                    if effective_bias != self._bias:
                        self._bias = effective_bias
                        self._setup = None
                        self._setup_stack.clear()
                        self._persist_state()
                if self._strategy_mode == "scalp_9m_3m":
                    self._advance_scalp_setup(prefix)
                else:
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
                latest = pd.Timestamp(frame3.iloc[index]["datetime"])
                if self._strategy_mode == "scalp_9m_3m":
                    self._try_scalp_decision(
                        quote, frame3.iloc[: index + 1], frame9, latest
                    )
                else:
                    self._try_mss_entry(
                        quote,
                        frame3.iloc[: index + 1],
                        frame9,
                        macro_frame,
                    )
            self._mark_latest(self._trigger_tf, frame3)

    def _on_retest_promoted(self) -> None:
        """Kích hoạt gửi thông báo tức thời ngay khi Setup pass L3 -> bắt đầu L4 (retest)."""
        if self._setup is None or self._setup.stage != "retest":
            return
        try:
            from .notifier import check_and_dispatch_l4_plan_alert
            last_price = float(self._last_quote.bid) if self._last_quote else None
            setup_dict = {
                "symbol": self.symbol,
                "stage": self._setup.stage,
                "retest_at": self._setup.retest_at.isoformat() if self._setup.retest_at else None,
                "trigger_tf": self._trigger_tf,
                "setup_tf": self._setup_tf,
                "macro_tf": self._macro_tf,
                "displacement_mult": self._displacement_mult,
                "zone": {
                    "side": self._setup.zone.side,
                    "lower": float(self._setup.zone.lower),
                    "upper": float(self._setup.zone.upper),
                    "kind": self._setup.zone.kind,
                    "formed_at": self._setup.zone.formed_at.isoformat() if hasattr(self._setup.zone, "formed_at") else None,
                },
            }
            check_and_dispatch_l4_plan_alert(self.settings, setup=setup_dict, last_price=last_price)
        except Exception as exc:
            logger.debug("Lỗi khi gửi thông báo L3->L4: %s", exc)

    def _advance_scalp_setup(self, frame9: pd.DataFrame) -> None:
        if frame9.empty:
            return
        self._local_bias = self._determine_local_bias(frame9)
        last = frame9.iloc[-1]
        last_time = pd.Timestamp(last["datetime"])
        if self._local_bias is None:
            self._setup = None
            self._record_gate(
                "local_bias",
                f"Confirmed {self._setup_tf} structure does not establish a local direction.",
                last_time,
                {f"clean_{self._setup_tf}_bars": len(frame9)},
            )
            return
        if self._setup is not None:
            zone = self._setup.zone
            invalidated = (
                (zone.side == "buy" and float(last["close"]) < zone.lower)
                or (zone.side == "sell" and float(last["close"]) > zone.upper)
            )
            if invalidated or zone.side != self._local_bias:
                self._setup = None
                self._persist_state()
            elif self._setup.stage == "candidate" and last_time > zone.formed_at:
                intersects = (
                    float(last["low"]) <= zone.upper
                    and float(last["high"]) >= zone.lower
                )
                if intersects:
                    self._setup.stage = "retest"
                    self._setup.retest_at = last_time
                    self._persist_state()
                    self._on_retest_promoted()
        zones = find_order_blocks(frame9, self._local_bias, left=self._swing_left) + find_fvgs(
            frame9, self._local_bias
        )
        eligible = [
            zone for zone in zones
            if zone.side == self._local_bias
            and pd.Timestamp(zone.formed_at) < last_time
            and not (
                (zone.side == "buy" and float(last["close"]) < zone.lower)
                or (zone.side == "sell" and float(last["close"]) > zone.upper)
            )
        ]
        if self._setup is not None and self._setup.stage == "retest":
            still_touching = (
                float(last["low"]) <= self._setup.zone.upper
                and float(last["high"]) >= self._setup.zone.lower
            )
            if still_touching or not eligible:
                return
            latest_zone = max(eligible, key=lambda zone: pd.Timestamp(zone.formed_at))
            if pd.Timestamp(latest_zone.formed_at) <= pd.Timestamp(self._setup.zone.formed_at):
                return
        if eligible:
            latest_zone = max(eligible, key=lambda zone: pd.Timestamp(zone.formed_at))
            if (
                self._setup is None
                or pd.Timestamp(latest_zone.formed_at) > pd.Timestamp(self._setup.zone.formed_at)
            ):
                self._setup = _PendingSetup(
                    zone=latest_zone,
                    stage="candidate",
                )
                self._persist_state()
        elif self._setup is None:
            self._record_gate(
                "zone",
                f"No valid {self._setup_tf} order block or fair-value gap matches local structure.",
                last_time,
                {"local_bias": self._local_bias, f"clean_{self._setup_tf}_bars": len(frame9)},
            )

    def _maybe_promote_3m_retest(self, frame3: pd.DataFrame) -> None:
        if frame3.empty:
            return
        last3 = frame3.iloc[-1]
        last3_time = pd.Timestamp(last3["datetime"])
        last_setup_time = self._last_closed_at.get(self._setup_tf)
        if last_setup_time is not None and last3_time < last_setup_time + TIMEFRAMES[self._setup_tf]:
            return

        if self._strategy_mode != "scalp_9m_3m" and self._setup_stack:
            surviving: list[_PendingSetup] = []
            promoted = False
            removed = False
            c_last = float(last3["close"])
            l_last = float(last3["low"])
            h_last = float(last3["high"])
            for item in self._setup_stack:
                z = item.zone
                if last3_time > pd.Timestamp(z.formed_at):
                    invalidated = (z.side == "buy" and c_last < z.lower) or (z.side == "sell" and c_last > z.upper)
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
            if promoted:
                self._on_retest_promoted()
            return

        if self._setup is None or self._setup.stage != "candidate":
            return
        zone = self._setup.zone
        if last3_time <= pd.Timestamp(zone.formed_at):
            return
        invalidated = (
            zone.side == "buy" and float(last3["close"]) < zone.lower
        ) or (zone.side == "sell" and float(last3["close"]) > zone.upper)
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
            self._on_retest_promoted()

    def _try_scalp_decision(
        self,
        quote: Quote,
        frame3: pd.DataFrame,
        frame9: pd.DataFrame,
        decision_at: pd.Timestamp,
    ) -> None:
        self._maybe_promote_3m_retest(frame3)
        setup = self._setup
        if setup is None:
            gate = "local_bias" if self._local_bias is None else "zone"
            reason = (
                f"Confirmed {self._setup_tf} structure does not establish a local direction."
                if gate == "local_bias"
                else f"No valid {self._setup_tf} setup is active."
            )
            self._record_gate(gate, reason, decision_at, {"local_bias": self._local_bias})
            return
        if setup.stage != "retest" or setup.retest_at is None:
            self._record_gate(
                "retest", f"Waiting for a closed {self._setup_tf}/{self._trigger_tf} retest of the setup zone.",
                decision_at, {"zone": [setup.zone.lower, setup.zone.upper]},
            )
            return
        confirmation_close = pd.Timestamp(frame3.iloc[-1]["datetime"]) + TIMEFRAMES[self._trigger_tf]
        if confirmation_close <= setup.retest_at:
            self._record_gate(
                "retest", f"{self._trigger_tf} confirmation must close after the retest starts.",
                decision_at, {"retest_at": setup.retest_at.isoformat()},
            )
            return
        if not has_mss_displacement(
            frame3,
            setup.zone.side,
            displacement_atr=self._displacement_mult,
            swing_window=self._swing_left,
        ):
            self._record_gate(
                "mss_displacement",
                f"No same-side {self._trigger_tf} MSS/displacement at the {self._displacement_mult:.2f} x ATR(14) threshold.",
                decision_at,
                {"confirmation_at": confirmation_close.isoformat(), "displacement_mult": self._displacement_mult},
            )
            return
        if len(frame3) < 14:
            self._record_gate(
                "data_quality", f"{self._trigger_tf} ATR(14) requires 14 clean closed bars.",
                decision_at, {f"clean_{self._trigger_tf}_bars": len(frame3)},
            )
            return
        current_atr = float(atr(frame3, period=14).iloc[-1])
        if pd.isna(current_atr) or current_atr <= 0:
            self._record_gate(
                "data_quality", f"{self._trigger_tf} ATR(14) is unavailable from clean closed bars.",
                decision_at, {},
            )
            return
        spread = quote.ask - quote.bid
        if spread <= 0:
            self._record_gate(
                "spread_floor", "A positive current spread is required for scalp TP sizing.",
                decision_at, {"spread": str(spread)},
            )
            return
        self._record_gate(
            "signal_ready",
            f"Closed {self._setup_tf} setup/retest and same-side {self._trigger_tf} confirmation are ready.",
            decision_at,
            {
                "side": setup.zone.side,
                f"atr_{self._trigger_tf}": current_atr,
                "spread": str(spread),
                "confirmation_at": confirmation_close.isoformat(),
            },
        )
        scalp_entry = entry_price(setup.zone.side, quote)
        self._ready_scalp_action = (
            setup.zone.side,
            self._stop_price(setup.zone, frame3, entry=scalp_entry),
            Decimal(str(current_atr)),
        )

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
        if self._is_forex_l2_only_symbol():
            if self._setup is not None or self._setup_stack:
                self._setup = None
                self._setup_stack.clear()
                self._persist_state()
            return
        last = frame9.iloc[-1]
        last_time = pd.Timestamp(last["datetime"])
        if self._bias is None:
            self._record_gate(
                "local_bias",
                f"SMC requires a confirmed {self._macro_tf} macro structure bias.",
                last_time,
                {"macro_bias": self._advisory_h1_bias, "local_bias": self._local_bias, "clean_bars": len(frame9)},
            )
            return

        # Đồng bộ _setup đơn lẻ vào _setup_stack nếu mới được khôi phục từ state cũ
        if not self._setup_stack and self._setup is not None:
            self._setup_stack = [self._setup]

        c_last = float(last["close"])
        l_last = float(last["low"])
        h_last = float(last["high"])
        is_counter_local = bool(self._local_bias is not None and self._local_bias != self._bias)

        # 1. Cập nhật vòng đời các vùng đang theo dõi trong Stack (loại vùng thủng, nâng hạng vùng vừa chạm)
        surviving: list[_PendingSetup] = []
        promoted = False
        state_changed = False
        for item in self._setup_stack:
            z = item.zone
            invalidated = (
                (z.side == "buy" and c_last < z.lower)
                or (z.side == "sell" and c_last > z.upper)
                or (self._bias != z.side)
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
                    promoted = True
                    state_changed = True
            surviving.append(item)

        if not surviving and self._local_bias is None and self._advisory_h1_bias is None and state_changed:
            self._bias = None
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

        # 2. Quét bộ vùng POI chuẩn tổ chức Luồng 1 V2 (Strong Institutional OB + Fresh CE + Smart Discount Pullback)
        enriched_pois: list[EnrichedPOI] = [
            ep for ep in find_institutional_pois(
                frame9,
                self._bias,
                left=self._swing_left,
                strong_ob_only=True,
                max_prior_touches=1,
                reject_deep_mitigated=True,
                is_counter_local=is_counter_local,
                discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
            )
            if pd.Timestamp(ep.zone.formed_at) < last_time
        ]

        existing_map = {(it.zone.kind, pd.Timestamp(it.zone.formed_at)): it for it in surviving}
        enriched_sorted = sorted(enriched_pois, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
        picked_eps = enriched_sorted[:L1_POI_STACK_SIZE]
        # Luôn bảo toàn 1 slot cho vùng cầu/cung gốc sâu nhất (Extreme Origin OB/FVG) ở chân sóng!
        if len(enriched_sorted) > L1_POI_STACK_SIZE:
            extreme_ep = min(
                enriched_sorted,
                key=lambda ep: ep.zone.lower if self._bias == "buy" else -ep.zone.upper,
            )
            if extreme_ep not in picked_eps:
                picked_eps[-1] = extreme_ep

        new_stack: list[_PendingSetup] = []
        seen_keys: set[tuple[str, pd.Timestamp]] = set()
        # Giữ ưu tiên các vùng đang trong pha retest chưa thủng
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
                if is_now_touch:
                    promoted = True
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
        if promoted:
            self._on_retest_promoted()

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
            self._record_gate(
                "zone",
                f"No fresh institutional {self._setup_tf} OB/FVG matches {self._bias} bias.",
                last_time,
                {"bias": self._bias, f"clean_{self._setup_tf}_bars": len(frame9)},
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
        px_dec = 2 if ("BTC" in sym_upper_fmt or "XAU" in sym_upper_fmt or "GOLD" in sym_upper_fmt) else (3 if "JPY" in sym_upper_fmt else 5)
        forex_l2_only = self._is_forex_l2_only_symbol()

        # =========================================================================
        # LUỒNG 1 V2: Institutional POI Stack (Strong OB + Fresh CE + 3-Zone Stack)
        # (Chỉ kích hoạt trên tài sản xu hướng BTC/XAU; nhóm Forex chuyên biệt Luồng 2)
        # =========================================================================
        l1_candidate = False
        l1_has_mss = False
        l1_zone: SMCZone | None = None
        l1_selected_setup: _PendingSetup | None = None

        if not forex_l2_only and not frame3.empty and confirmation_close is not None:
            active_setups = list(self._setup_stack) if self._setup_stack else ([setup] if setup is not None else [])
            c3_last = float(frame3.iloc[-1]["close"])
            retested_setups = [
                s for s in active_setups
                if s.stage == "retest"
                and self._bias == s.zone.side
                and s.retest_at is not None
                and confirmation_close > s.retest_at
                and not (
                    (s.zone.side == "buy" and c3_last < s.zone.lower)
                    or (s.zone.side == "sell" and c3_last > s.zone.upper)
                )
            ]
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
                    max_penetration_atr=1.0,
                    min_wick_body_ratio=1.5,
                )
                has_sfp = sfp_res.is_sweep and sfp_res.side == chosen_s.zone.side
                if has_mss or has_sfp:
                    l1_candidate = True
                    l1_has_mss = bool(has_mss)
                    l1_zone = chosen_s.zone
                    l1_selected_setup = chosen_s

        # =========================================================================
        # LUỒNG 2: Standalone SFP Liquidity Sweep Model (Key Liquidity & Confluence)
        # (Luôn đánh giá độc lập — không để L1 nuốt mất L2 cùng nến)
        # =========================================================================
        l2_candidate = False
        l2_score = 0.0
        l2_zone: SMCZone | None = None
        standalone_sfp = None
        l2_target_opposing: Decimal | None = None
        if not frame3.empty:
            c_last_price = float(frame3.iloc[-1]["close"])
            ext_pools = liquidity_context.get_external_liquidity_pools(self.symbol, htf_frame=frame9)
            req_pool_score, ctx_guard_note = liquidity_context.get_effective_min_pool_score(
                self.symbol, c_last_price, confirmation_close, base_score=2.5
            )
            standalone_sfp = find_standalone_sfp_sweep(
                frame_trigger=frame3,
                bias=self._bias,
                setup_frame=frame9,
                macro_frame=frame_macro,
                swing_left=self._swing_left,
                max_penetration_atr=self._max_penetration_atr,
                min_wick_body_ratio=self._min_wick_body_ratio,
                eqh_tolerance_atr=self._eqh_tolerance_atr,
                min_pool_score=req_pool_score,
                external_pools=ext_pools,
            )
            tier_tag = (
                f"[{standalone_sfp.liquidity_pool.tier.upper()} {standalone_sfp.liquidity_pool.score:.1f}đ] "
                if standalone_sfp.liquidity_pool
                else ""
            )
            pool_info = (
                f"{tier_tag}{standalone_sfp.liquidity_pool.name}"
                if standalone_sfp.liquidity_pool
                else ("SSL (đáy)" if self._bias == "buy" else "BSL (đỉnh)")
            )
            target_kind = "SSL (đáy)" if self._bias == "buy" else "BSL (đỉnh)"
            if standalone_sfp.is_sweep and standalone_sfp.swept_swing:
                self._latest_sfp_status = (
                    f"✅ ĐÃ QUÉT {pool_info} {standalone_sfp.swept_swing.price:.{px_dec}f} "
                    f"(Râu={standalone_sfp.rejection_wick:.{px_dec}f}) -> Kích hoạt SFP!"
                )
                if standalone_sfp.side == self._bias:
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
                        f"🔍 Rình quét {target_kind} khung {self._setup_tf}/{self._macro_tf}{guard_suffix}"
                    )

        # Nếu không có ứng viên nào kích hoạt: ghi log gate phù hợp và dừng
        if not l1_candidate and not l2_candidate:
            if forex_l2_only:
                gate_key = "retest"
                l1_info = "Tắt trên Forex (Chuyên biệt L2)"
            elif setup is None:
                gate_key = "zone"
                l1_info = f"Chờ tạo {self._setup_tf} OB/FVG"
            elif setup.stage != "retest" or self._bias != setup.zone.side:
                gate_key = "retest"
                l1_info = f"Chờ retest {setup.zone.kind.upper()} [{setup.zone.lower:.{px_dec}f} - {setup.zone.upper:.{px_dec}f}]"
            else:
                gate_key = "mss_displacement"
                l1_info = f"Đang retest {setup.zone.kind.upper()}, chờ nến xác nhận"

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

        # Sắp xếp thứ tự ưu tiên thông minh khi L1 và L2 nổ cùng 1 nến:
        # - Nếu L2 quét trúng cản hạng nặng (Key Map / Điểm Tựa Tuần / Râu Thanh Lý H1 / PDH/PDL >= 3.4đ) -> L2 ưu tiên trước L1!
        # - Nếu ứng viên ưu tiên bị Khiên Chống Bẫy chặn, tự động chuyển sang ứng viên còn lại trên cùng nến (không nuốt mất L2).
        candidate_queue: list[tuple[str, SMCZone, Decimal | None]] = []
        if l1_candidate and l2_candidate and l1_zone is not None and l2_zone is not None:
            if l2_score >= HIGH_CONVICTION_L2_SCORE:
                candidate_queue = [("L2", l2_zone, l2_target_opposing), ("L1", l1_zone, None)]
            else:
                candidate_queue = [("L1", l1_zone, None), ("L2", l2_zone, l2_target_opposing)]
        elif l1_candidate and l1_zone is not None:
            candidate_queue = [("L1", l1_zone, None)]
        elif l2_candidate and l2_zone is not None:
            candidate_queue = [("L2", l2_zone, l2_target_opposing)]

        selected_flow: str | None = None
        active_zone: SMCZone | None = None
        trade_side: Bias = "buy"
        entry = Decimal("0")
        stop = Decimal("0")
        risk = Decimal("0")
        target_sfp_opposing: Decimal | None = None

        for flow_tag, cand_zone, cand_opp_tp in candidate_queue:
            cand_side = cand_zone.side
            cand_entry = entry_price(cand_side, quote)
            try:
                cand_stop = self._stop_price(cand_zone, frame3, entry=cand_entry)
            except ValueError as exc:
                self._entry_block_reason = str(exc)
                self._record_gate("data_quality", str(exc), confirmation_close, {"flow": flow_tag})
                self._record_candidate_rejection("data_quality", str(exc), confirmation_close, {"flow": flow_tag})
                continue

            cand_risk = abs(cand_entry - cand_stop)
            if cand_risk <= 0:
                self._entry_block_reason = "Risk/reward is below 1:1."
                details = {"risk": str(cand_risk), "reward": "0", "flow": flow_tag}
                self._record_gate("risk_reward", self._entry_block_reason, confirmation_close, details)
                self._record_candidate_rejection(
                    "risk_reward", self._entry_block_reason, confirmation_close, details
                )
                continue

            # Bản đồ Plan chuyên phục vụ Luồng 2 (Liquidity Sweep) + Khiên Tin Đỏ;
            # ở Luồng 1 (thuận xu hướng vĩ mô 4H), không chặn PDH/PDL/PWH/D1 để không lỡ sóng Breakout, chỉ tránh đâm sát cực trị Tháng (PMH/PML < 0.6R).
            if flow_tag == "L1":
                wall_block = liquidity_context.check_htf_wall_room_gate(
                    self.symbol,
                    cand_side,
                    cand_entry,
                    cand_risk,
                    min_room_rr=Decimal("0.6"),
                    htf_frame=frame9,
                )
                if wall_block:
                    self._entry_block_reason = wall_block
                    details = {"side": cand_side, "entry": str(cand_entry), "risk": str(cand_risk), "flow": flow_tag}
                    self._record_gate("htf_wall_room", wall_block, confirmation_close, details)
                    self._record_candidate_rejection(
                        "htf_wall_room", wall_block, confirmation_close, details
                    )
                    continue

            # Khiên Chống Bẫy Thông Minh 24/7 (Doji ngược xung lực, Giờ chết giao phiên / Cuối tuần thiếu MSS, FVG mồi nhử dưới OB)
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
                swing_left=self._swing_left,
            )
            if trap_code and trap_reason:
                self._entry_block_reason = trap_reason
                bar_iso = pd.Timestamp(frame3.iloc[-1]["datetime"]).isoformat() if not frame3.empty else None
                details = {
                    "trap_code": trap_code,
                    "flow": flow_tag,
                    "side": cand_side,
                    "entry": str(cand_entry),
                    "stop": str(cand_stop),
                    "sl_dist": str(cand_risk),
                }
                self._record_gate("antitrap_shield", trap_reason, confirmation_close, details)
                self._record_candidate_rejection("antitrap_shield", trap_reason, confirmation_close, details)
                try:
                    tuning_journal.append_event(
                        "blocked",
                        {
                            "symbol": self.symbol,
                            "gate": "antitrap_shield",
                            "trap_code": trap_code,
                            "reason": trap_reason,
                            "flow": flow_tag,
                            "side": cand_side,
                            "bar_time": bar_iso,
                            "entry": str(cand_entry),
                            "stop": str(cand_stop),
                            "sl_dist": str(cand_risk),
                        },
                    )
                except Exception:
                    pass
                continue

            # Ứng viên hợp lệ vượt toàn bộ cổng an toàn!
            self._entry_block_reason = None
            selected_flow = flow_tag
            active_zone = cand_zone
            trade_side = cand_side
            entry = cand_entry
            stop = cand_stop
            risk = cand_risk
            target_sfp_opposing = cand_opp_tp
            break

        if selected_flow is None or active_zone is None:
            return

        model_1_triggered = selected_flow == "L1"
        model_2_triggered = selected_flow == "L2"

        min_reward = risk * Decimal("1.5")
        max_reward = risk * Decimal("2.5")
        target = self._select_target(
            trade_side,
            entry,
            frame9,
            frame_macro,
            macro_label,
            min_reward=min_reward,
            max_reward=max_reward,
            frame_trigger=frame3,
        )
        default_reward = risk * Decimal("1.8")
        if target_sfp_opposing is not None and abs(target_sfp_opposing - entry) >= min_reward:
            opp_reward = abs(target_sfp_opposing - entry)
            if opp_reward > max_reward:
                target = entry + max_reward if trade_side == "buy" else entry - max_reward
            else:
                target = target_sfp_opposing
        elif target is None:
            target = entry + default_reward if trade_side == "buy" else entry - default_reward
        else:
            reward = abs(target - entry)
            if reward > max_reward:
                target = entry + max_reward if trade_side == "buy" else entry - max_reward
            elif reward < min_reward:
                target = entry + min_reward if trade_side == "buy" else entry - min_reward

        # Khống chế sàn/trần TP tự động co giãn theo căn bậc 2 của khung Trigger thực tế (chuẩn hóa gốc 15m = 1.0)
        tf_mins = TIMEFRAMES.get(self._trigger_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
        tf_scale = Decimal(str(round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)))

        sym_upper = self.symbol.strip().upper()
        if "BTC" in sym_upper:
            tp_ceiling = Decimal("1700.0") * tf_scale
            tp_floor = Decimal("450.0") * tf_scale
        elif "XAU" in sym_upper or "GOLD" in sym_upper:
            tp_ceiling = Decimal("36.0") * tf_scale
            tp_floor = Decimal("10.0") * tf_scale
        elif "JPY" in sym_upper:
            tp_ceiling = Decimal("0.900") * tf_scale   # 15m: 90p | 5m Smart Scalp (~0.577x): ~52p
            tp_floor = Decimal("0.220") * tf_scale     # 15m: 22p | 5m Smart Scalp (~0.577x): ~12.7p
        elif any(c in sym_upper for c in ("EUR", "GBP", "AUD", "NZD", "USD")):
            tp_ceiling = Decimal("0.00550") * tf_scale
            tp_floor = Decimal("0.00120") * tf_scale
        else:
            tp_ceiling = risk * Decimal("3.0")
            tp_floor = risk * Decimal("1.5")

        reward = abs(target - entry)
        if reward > tp_ceiling:
            target = entry + tp_ceiling if trade_side == "buy" else entry - tp_ceiling
        elif reward < tp_floor:
            target = entry + tp_floor if trade_side == "buy" else entry - tp_floor

        # Đón đầu (front-run 0.15x ATR) trước các cản cứng HTF chỉ áp dụng cho Luồng 2 (đảo chiều/quét thanh khoản);
        # Luồng 1 đánh thuận xu hướng vĩ mô 4H giữ nguyên TP để ăn trọn nhịp phá vỡ (Breakout) & nuôi sóng Runner.
        if (not model_1_triggered) and (not frame3.empty) and len(frame3) >= 14:
            try:
                trig_atr_val = float(atr(frame3, period=14).iloc[-1])
                if trig_atr_val > 0:
                    target = liquidity_context.adjust_tp_for_htf_barriers(
                        self.symbol,
                        trade_side,
                        entry,
                        target,
                        trig_atr_val,
                        min_reward=risk * Decimal("1.2"),
                        htf_frame=frame9,
                    )
            except Exception:
                pass
        reward = abs(target - entry)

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
        self._journal_signal(
            "L1" if model_1_triggered else "L2", trade_side, entry, stop, target,
            frame3, standalone_sfp, l1_selected_setup if model_1_triggered else setup, confirmation_close,
        )
        if model_1_triggered and l1_selected_setup is not None and self._setup_stack:
            self._setup_stack = [it for it in self._setup_stack if it is not l1_selected_setup]
            self._sync_primary_setup()
        else:
            self._setup = None
            self._setup_stack.clear()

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
        """Ghi đặc trưng tín hiệu + tham số đang chạy vào journal phục vụ tinh chỉnh (không bao giờ ném lỗi)."""
        self._ready_ctx = None
        try:
            last = frame3.iloc[-1]
            atr_val = float(atr(frame3, period=14).iloc[-1])
            body = abs(float(last["close"]) - float(last["open"]))
            ctx: dict[str, object] = {
                "symbol": self.symbol, "flow": flow, "side": side,
                "bar_time": None if decision_at is None else pd.Timestamp(decision_at).isoformat(),
                "entry": entry, "stop": stop, "target": target, "sl_dist": abs(entry - stop),
                "atr": atr_val, "body_atr": (body / atr_val) if atr_val > 0 else None,
                "params": {
                    "trigger_tf": self._trigger_tf, "setup_tf": self._setup_tf, "macro_tf": self._macro_tf,
                    "displacement_mult": self._displacement_mult, "buffer_atr_mult": self._buffer_atr_mult,
                    "swing_left": self._swing_left, "max_penetration_atr": self._max_penetration_atr,
                    "min_wick_body_ratio": self._min_wick_body_ratio, "eqh_tolerance_atr": self._eqh_tolerance_atr,
                },
            }
            if flow == "L2" and standalone_sfp is not None and atr_val > 0:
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
            if flow == "L1" and setup is not None:
                zone = setup.zone
                ctx["zone_kind"] = zone.kind
                ctx["zone_lower"] = zone.lower
                ctx["zone_upper"] = zone.upper
            self._ready_ctx = ctx
            tuning_journal.append_event("signal", ctx)
        except Exception:
            self._ready_ctx = None

    def _try_entry(self, quote: Quote) -> None:
        if self._strategy_mode == "scalp_9m_3m":
            self._try_scalp_entry(quote)
            return
        prepared = getattr(self, "_ready_to_open", None)
        self._ready_to_open = None
        if prepared is None:
            return
        side, stop, target = prepared
        reason = self._entry_gate_reason(quote)
        if reason:
            self._entry_block_reason = reason
            gate_name = self._entry_gate_name(reason)
            self._record_gate(gate_name, reason, self._latest_gate_timestamp(), {})
            self._record_candidate_rejection(gate_name, reason, self._latest_gate_timestamp(), {})
            ctx = getattr(self, "_ready_ctx", None) or {}
            tuning_journal.append_event(
                "blocked",
                {"symbol": self.symbol, "gate": gate_name, "reason": reason, "flow": ctx.get("flow"), "side": ctx.get("side")},
            )
            if gate_name == "circuit_breaker":
                try:
                    from .notifier import notify_circuit_breaker_blocked

                    planned_entry = ctx.get("entry") if ctx.get("entry") is not None else entry_price(side, quote)
                    notify_circuit_breaker_blocked(
                        self.settings,
                        symbol=self.symbol,
                        side=side,
                        entry_price=planned_entry,
                        stop_loss=stop,
                        take_profit=target,
                        reason=reason,
                        flow=str(ctx["flow"]) if ctx.get("flow") is not None else None,
                        bar_time=str(ctx["bar_time"]) if ctx.get("bar_time") is not None else None,
                        context=ctx,
                    )
                except Exception as exc:
                    logger.debug("Lỗi gửi thông báo Telegram khi Circuit Breaker chặn entry: %s", exc)
            return
        try:
            position = self.executor.open_position_with_risk(
                self.symbol,
                side,
                stop,
                target,
            )
        except Exception as exc:
            self._entry_block_reason = str(exc)
            self._record_candidate_rejection(
                self._entry_gate_name(str(exc)), str(exc), self._latest_gate_timestamp(), {}
            )
            return
        self._record_fill(position, "auto_smc", None)
        _ctx = getattr(self, "_ready_ctx", None) or {}
        tuning_journal.append_event(
            "filled",
            {"symbol": self.symbol, "position_id": position.position_id, "flow": _ctx.get("flow"),
             "side": _ctx.get("side"), "entry_price": position.entry_price,
             "stop_loss": position.stop_loss, "take_profit": position.take_profit},
        )
        self._ready_ctx = None
        self._setup = None
        self._setup_stack.clear()
        self._entry_block_reason = None
        self._persist_state()

    def _try_scalp_entry(self, quote: Quote) -> None:
        action = self._ready_scalp_action
        self._ready_scalp_action = None
        if action is None:
            return
        side, stop, current_atr = action
        gate = self._scalp_entry_gate(quote)
        if gate is not None:
            gate_name, reason = gate
            details = {"symbol": quote.symbol, "spread": str(quote.ask - quote.bid)}
            self._entry_block_reason = reason
            self._record_gate(gate_name, reason, self._latest_gate_timestamp(), details)
            self._record_candidate_rejection(
                gate_name, reason, self._latest_gate_timestamp(), details
            )
            return
        cycle = self.store.get_active_scalp_cycle()
        if cycle is not None and cycle.symbol.strip().casefold() != self.symbol.strip().casefold():
            cycle = None
        try:
            if cycle is None:
                created, position = self.executor.open_scalp_cycle_with_risk(
                    self.symbol, side, stop, current_atr
                )
                self._observed_cycle_id = created.cycle_id
                self._funnel_counts["cycles"] += 1
                self._record_fill(position, "auto_scalp", created.cycle_id)
                self._latest_gate = {
                    "gate": "filled",
                    "reason": "Scalp cycle opened after all entry gates passed.",
                    "timestamp": pd.to_datetime(
                        position.opened_at_msc, unit="ms", utc=True
                    ).isoformat(),
                    "measurements": {"cycle_id": created.cycle_id, "fill_count": 1},
                }
            else:
                if cycle.side != side:
                    self._record_gate(
                        "local_bias",
                        "A live scalp cycle only accepts same-side confirmations.",
                        self._latest_gate_timestamp(),
                        {"cycle_side": cycle.side, "confirmation_side": side},
                    )
                    return
                positions = self.store.get_scalp_cycle_positions(cycle.cycle_id)
                if len(positions) != cycle.fill_count:
                    raise RuntimeError("Scalp cycle membership is incomplete.")
                if cycle.fill_count >= 4:
                    details = {"fill_count": cycle.fill_count, "maximum": 4}
                    reason = "Scalp cycle already has the maximum of four fills."
                    self._record_gate("risk_budget", reason, self._latest_gate_timestamp(), details)
                    self._record_candidate_rejection(
                        "risk_budget", reason, self._latest_gate_timestamp(), details
                    )
                    return
                position = self.executor.add_scalp_cycle_position_with_risk(
                    cycle.cycle_id
                )
                added_positions = [*positions, position]
                new_average = _weighted_average_entry(added_positions)
                take_profit = position.take_profit
                self._record_fill(position, "auto_scalp", cycle.cycle_id)
                self._latest_gate = {
                    "gate": "filled",
                    "reason": "DCA fill added after adverse price and fresh confirmation.",
                    "timestamp": pd.to_datetime(
                        position.opened_at_msc, unit="ms", utc=True
                    ).isoformat(),
                    "measurements": {
                        "cycle_id": cycle.cycle_id,
                        "fill_count": cycle.fill_count + 1,
                        "weighted_average_entry": str(new_average),
                        "take_profit": str(take_profit),
                        "frozen_atr": str(cycle.frozen_atr),
                    },
                }
            self._entry_block_reason = None
            self._setup = None
        except Exception as exc:
            text = str(exc)
            gate_name = (
                "daily_loss" if "daily loss" in text.casefold()
                else "adverse_price" if "adverse" in text.casefold()
                else "risk_budget" if "risk" in text.casefold() or "budget" in text.casefold()
                else "recovery"
            )
            self._entry_block_reason = text
            details = {"side": side, "stop_loss": str(stop)}
            self._record_gate(gate_name, text, self._latest_gate_timestamp(), details)
            self._record_candidate_rejection(
                gate_name, text, self._latest_gate_timestamp(), details
            )

    def _entry_gate_name(self, reason: str) -> str:
        text = reason.casefold()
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

    def _scalp_entry_gate(self, quote: Quote) -> tuple[str, str] | None:
        if quote.symbol.casefold() != self.symbol.casefold():
            return "quote_freshness", "Quote does not match the selected symbol."
        age_method = getattr(self.market_data, "get_quote_age_seconds", None)
        age = age_method(quote.symbol) if callable(age_method) else None
        if age is None or age > MAX_QUOTE_AGE_SECONDS:
            return "quote_freshness", "A fresh quote is required."
        if (
            not self._history_ready
            or not getattr(self.executor, "recovery_complete", True)
            or getattr(self.market_data, "connected", True) is False
        ):
            return "recovery", self._recovery_block_reason() or "Paper recovery is incomplete."
        if not self._bypass_daily_loss and self._baseline_equity is None:
            return "daily_loss", "Daily baseline is unavailable."
        if not self._bypass_daily_loss:
            try:
                if daily_loss_reached(self._baseline_equity, self.executor.current_equity()):
                    return "daily_loss", "Daily loss limit reached."
            except Exception as exc:
                return "recovery", f"Current equity unavailable: {exc}"
        if quote.ask <= quote.bid:
            return "spread_floor", "A positive current spread is required."
        active_cycle = self.store.get_active_scalp_cycle()
        sym_cycle = (
            active_cycle
            if (active_cycle is not None and active_cycle.symbol.strip().casefold() == self.symbol.strip().casefold())
            else None
        )
        if sym_cycle is None:
            for position in self.store.get_open_positions():
                if position.symbol.strip().casefold() == self.symbol.strip().casefold():
                    if self.store.get_position_origin(position.position_id) not in ("manual",):
                        return "recovery", f"Another auto-managed position blocks a new scalp cycle for {self.symbol}."
        return None

    def _latest_gate_timestamp(self) -> pd.Timestamp | None:
        if self._latest_gate is None or self._latest_gate.get("timestamp") is None:
            return None
        return pd.Timestamp(str(self._latest_gate["timestamp"]))

    def _record_fill(
        self, position: PaperPosition, origin: str, cycle_id: str | None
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

    def _sync_cycle_transition(self) -> None:
        active = self.store.get_active_scalp_cycle()
        if active is not None and active.symbol.strip().casefold() != self.symbol.strip().casefold():
            active = None
        active_id = None if active is None else active.cycle_id
        if self._observed_cycle_id is not None and active_id != self._observed_cycle_id:
            closed = self.store.get_latest_scalp_cycle()
            if closed is not None and closed.cycle_id == self._observed_cycle_id:
                at = (
                    None if closed.closed_at_msc is None
                    else pd.to_datetime(closed.closed_at_msc, unit="ms", utc=True)
                )
                self._record_diagnostic(
                    "cycle_close",
                    at,
                    {
                        "cycle_id": closed.cycle_id,
                        "reason": closed.close_reason,
                        "risk_budget": str(closed.risk_budget),
                        "planned_loss_to_stop": None,
                        "actual_realized_pnl": (
                            None if closed.realized_pnl is None else str(closed.realized_pnl)
                        ),
                    },
                    key=("cycle_close", closed.cycle_id),
                )
        self._observed_cycle_id = active_id

    def _cycle_snapshot(self) -> dict[str, object] | None:
        active = self.store.get_active_scalp_cycle()
        latest = self.store.get_latest_scalp_cycle()
        cycle = (
            active
            if (active is not None and active.symbol.strip().casefold() == self.symbol.strip().casefold())
            else None
        )
        if (
            cycle is None
            and latest is not None
            and latest.symbol.strip().casefold() == self.symbol.strip().casefold()
        ):
            cycle = latest
        if cycle is None:
            return None
        status_method = getattr(self.executor, "scalp_cycle_status", None)
        service_status = status_method() if callable(status_method) else {}
        return {
            "cycle_id": cycle.cycle_id,
            "status": cycle.status,
            "symbol": cycle.symbol,
            "side": cycle.side,
            "fill_count": cycle.fill_count,
            "stop_loss": str(cycle.stop_loss),
            "take_profit": str(cycle.take_profit),
            "frozen_atr": str(cycle.frozen_atr),
            "risk_budget": str(cycle.risk_budget),
            "planned_loss_to_stop": service_status.get("planned_loss_to_stop"),
            "actual_realized_pnl": (
                service_status.get("actual_realized_pnl")
                if cycle.status == "closed"
                else None
            ),
            "opened_at_msc": cycle.opened_at_msc,
            "closed_at_msc": cycle.closed_at_msc,
            "close_reason": cycle.close_reason,
        }

    def _rolling_fill_count(self) -> int:
        now_msc = (
            self._last_quote.time_msc
            if self._last_quote is not None
            else int(datetime.now(timezone.utc).timestamp() * 1000)
        )
        cutoff = now_msc - 60 * 60 * 1000
        origin = "auto_scalp" if self._strategy_mode == "scalp_9m_3m" else "auto_smc"
        method = getattr(self.store, "get_auto_fills_opened_since", None)
        if callable(method):
            return method(cutoff, origin=origin)
        positions = [
            *self.store.get_open_positions(),
            *(trade.position for trade in self.store.get_history(limit=10_000)),
        ]
        return sum(
            1 for position in positions
            if position.opened_at_msc >= cutoff
            and self.store.get_position_origin(position.position_id) == origin
        )

    def _rolling_cycle_count(self) -> int:
        now_msc = (
            self._last_quote.time_msc
            if self._last_quote is not None
            else int(datetime.now(timezone.utc).timestamp() * 1000)
        )
        method = getattr(self.store, "get_scalp_cycles_opened_since", None)
        if callable(method):
            return method(now_msc - 60 * 60 * 1000)
        cycle = self.store.get_active_scalp_cycle()
        if cycle is not None and cycle.symbol.strip().casefold() != self.symbol.strip().casefold():
            cycle = None
        return int(cycle is not None and cycle.opened_at_msc >= now_msc - 60 * 60 * 1000)

    def _entry_gate_reason(self, quote: Quote) -> str | None:
        reason = self._recovery_block_reason()
        if reason:
            return reason
        if quote.symbol.casefold() != self.symbol.casefold():
            return "Quote does not match the selected symbol."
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
            has_manual = False
            for p in positions:
                try:
                    if self.store.get_position_origin(p.position_id) == "manual":
                        has_manual = True
                        break
                except Exception:
                    pass
            if has_manual:
                return f"Manual position for {self.symbol} is open; skipping overlapping Auto entry."
            return f"A paper position for {self.symbol} is already open."
        auto_positions = []
        for p in self.store.get_open_positions():
            try:
                origin = self.store.get_position_origin(p.position_id)
            except Exception:
                origin = "auto_smc"
            if origin != "manual":
                auto_positions.append(p)
        if len(auto_positions) >= MAX_CONCURRENT_AUTO_POSITIONS:
            return f"Risk budget reached: Maximum concurrent positions ({MAX_CONCURRENT_AUTO_POSITIONS}) open across active symbols."
        if not self._bypass_daily_loss and self._baseline_equity is None:
            return "Daily baseline is unavailable."
        if not self._bypass_daily_loss:
            try:
                equity = self.executor.current_equity()
                if daily_loss_reached(self._baseline_equity, equity):
                    _, next_dt, _ = get_current_session_checkpoint(quote.time_msc)
                    return f"Session loss limit reached. Paused until {next_dt.strftime('%H:%M')}."
            except Exception as exc:
                return f"Current equity unavailable: {exc}"
            try:
                recent_trades = []
                for t in self.store.get_history(limit=50):
                    if t.position.symbol.strip().casefold() != self.symbol.strip().casefold():
                        continue
                    try:
                        t_origin = self.store.get_position_origin(t.position.position_id)
                    except Exception:
                        t_origin = "auto_smc"
                    if t_origin != "manual":
                        recent_trades.append(t)
                in_cooldown, count, remaining_ms = check_consecutive_losses(
                    recent_trades,
                    max_losses=2,
                    cooldown_ms=2 * 3600 * 1000,
                    current_time_msc=quote.time_msc,
                )
                if in_cooldown:
                    remaining_min = max(1, int(remaining_ms / (60 * 1000)))
                    return (
                        f"Circuit breaker active: {count} consecutive stop losses for {self.symbol}. "
                        f"Cooldown for {remaining_min}m."
                    )
            except Exception as exc:
                logger.warning("Lỗi kiểm tra circuit breaker cho %s: %s", self.symbol, exc)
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
    ) -> Decimal | None:
        setup_label = "9m" if self._setup_tf == "9min" else self._setup_tf
        candidates = []
        # Ưu tiên bể thanh khoản cấu trúc khung Setup (1H) -> Macro (4H) trước, sau đó mới fallback về Trigger (15m)
        candidates.append((frame9, self._setup_tf))
        if setup_label != self._setup_tf:
            candidates.append((frame9, setup_label))
        candidates.append((frame_macro, macro_label))
        if macro_label != "H4":
            candidates.append((frame_macro, "H4"))
        if frame_trigger is not None and not frame_trigger.empty:
            candidates.append((frame_trigger, self._trigger_tf))
        elif self._trigger_tf in self._frames and not self._frames[self._trigger_tf].empty:
            candidates.append((self._frames[self._trigger_tf], self._trigger_tf))
        fallback: Decimal | None = None
        for frame, timeframe in candidates:
            if frame.empty:
                continue
            target_zones = self._liquidity_zones(frame, side, timeframe)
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

    def _liquidity_zones(self, frame: pd.DataFrame, side: Bias, timeframe: str) -> list[Zone]:
        kind = "high" if side == "buy" else "low"
        target_bias = "sell" if side == "buy" else "buy"
        return [
            Zone(
                lower=swing.price,
                upper=swing.price,
                kind="pivot",
                bias=target_bias,
                timeframe=timeframe,
                label=f"{timeframe} {kind} liquidity",
            )
            for swing in confirmed_swings(frame, left=self._swing_left, right=self._swing_left)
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

    def _stop_price(
        self,
        zone: SMCZone,
        frame3: pd.DataFrame,
        entry: Decimal | None = None,
    ) -> Decimal:
        if len(frame3) < 14:
            raise ValueError(f"{self._trigger_tf} ATR(14) requires 14 closed candles.")
        current_atr = float(atr(frame3, period=14).iloc[-1])
        if pd.isna(current_atr) or current_atr <= 0:
            raise ValueError(f"{self._trigger_tf} ATR(14) is unavailable.")
        atr_dec = Decimal(str(round(current_atr, 4)))
        buffer = atr_dec * Decimal(str(self._buffer_atr_mult))
        zone_edge = Decimal(str(zone.lower if zone.side == "buy" else zone.upper))
        zone_stop = zone_edge - buffer if zone.side == "buy" else zone_edge + buffer

        if entry is None:
            return zone_stop

        # 1. Tính SL theo cấu trúc nến quét cục bộ (Local Structure Swing) kết hợp biên ngoài vùng OB/FVG (Luồng 1)
        retest_window = min(len(frame3), max(6, self._swing_left * 3))
        recent = frame3.tail(retest_window)
        local_buffer = min(buffer, atr_dec * Decimal("0.6"))
        zone_protective = zone_edge - local_buffer if zone.side == "buy" else zone_edge + local_buffer
        include_zone_edge = str(getattr(zone, "kind", "")).lower() != "sfp_sweep"

        if zone.side == "buy":
            local_lowest = Decimal(str(float(recent["low"].min())))
            stop_candidate = local_lowest - local_buffer
            if include_zone_edge:
                stop_candidate = min(stop_candidate, zone_protective)
        else:
            local_highest = Decimal(str(float(recent["high"].max())))
            stop_candidate = local_highest + local_buffer
            if include_zone_edge:
                stop_candidate = max(stop_candidate, zone_protective)

        # 2. Biên độ SL động theo ATR thực tế & khung thời gian Trigger (hỗ trợ cả Swing 15m lẫn Smart Scalp 5m/9m)
        tf_mins = TIMEFRAMES.get(self._trigger_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
        max_tf_scale = Decimal(str(round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)))

        sym_upper = self.symbol.strip().upper()
        if "BTC" in sym_upper:
            min_dist = max(Decimal("160.0"), min(Decimal("280.0"), atr_dec * Decimal("0.85")))
            max_dist = Decimal("850.0") * max_tf_scale
        elif "XAU" in sym_upper or "GOLD" in sym_upper:
            min_dist = max(Decimal("3.5"), min(Decimal("6.0"), atr_dec * Decimal("0.75")))
            max_dist = Decimal("18.0") * max_tf_scale
        elif "JPY" in sym_upper:
            min_dist = max(Decimal("0.065"), min(Decimal("0.150"), atr_dec * Decimal("0.80")))
            max_dist = Decimal("0.450") * max_tf_scale
        elif any(c in sym_upper for c in ("EUR", "GBP", "AUD", "NZD", "USD")):
            min_dist = max(Decimal("0.00050"), min(Decimal("0.00080"), atr_dec * Decimal("0.80")))
            max_dist = Decimal("0.00250") * max_tf_scale
        else:
            min_dist = max(Decimal("0.00100"), atr_dec * Decimal("0.85"))
            max_dist = max(min_dist * Decimal("2"), atr_dec * Decimal("3.5"))

        # Hệ số đệm mở rộng trần biến động cho Phiên Mỹ (14:00 - 21:00 UTC) dựa trên thời gian thực của cây nến
        try:
            if "datetime" in frame3.columns and not frame3.empty:
                curr_hour_utc = int(pd.to_datetime(frame3.iloc[-1]["datetime"], utc=True).hour)
            else:
                curr_hour_utc = datetime.now(timezone.utc).hour
            if 14 <= curr_hour_utc <= 21:
                max_dist = max_dist * Decimal("1.25")
                # Chỉ nâng sàn SL phiên Mỹ khi ATR thực sự cao, tránh phình SL lúc cuối phiên thanh khoản mỏng
                min_dist = max(min_dist, min(max_dist * Decimal("0.35"), atr_dec * Decimal("0.95")))
        except Exception:
            pass

        # 3. Kẹp SL vào trong dải [min_dist, max_dist] trên phía an toàn của entry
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
        boundary_msc = int(start_dt.timestamp() * 1000)
        active_positions = self.store.get_positions_active_at(boundary_msc)
        if active_positions and not self._has_boundary_ticks(active_positions, start_dt):
            raise RuntimeError("No saved quote is available at or before the session boundary.")
        equity = self.executor.equity_at(boundary_msc)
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
        if self._enabled and not getattr(self.executor, "recovery_complete", True):
            error = getattr(self.executor, "recovery_error", None)
            return f"Paper position recovery is incomplete{': ' + error if error else '.'}"
        if self._enabled and getattr(self.market_data, "connected", True) is False:
            return "Market data recovery is incomplete."
        if self._enabled and self._last_quote is None:
            return "A fresh quote is required."
        if self._enabled and self._last_quote is not None:
            age_method = getattr(self.market_data, "get_quote_age_seconds", None)
            age = age_method(self._last_quote.symbol) if callable(age_method) else None
            if age is None or age > MAX_QUOTE_AGE_SECONDS:
                return "A fresh quote is required."
        if self._enabled and not self._bypass_daily_loss and self._baseline_equity is None:
            return "Daily baseline is unavailable."
        if self._enabled and not self._bypass_daily_loss and self._baseline_equity is not None:
            try:
                if daily_loss_reached(
                    self._baseline_equity,
                    self.executor.current_equity(),
                    DAILY_LOSS_FRACTION,
                ):
                    return "Daily loss limit reached."
            except Exception as exc:
                return f"Current equity unavailable: {exc}"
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
                self._sync_primary_setup()
            else:
                self._setup = primary
                self._setup_stack = [primary]
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            self._setup = None
            self._setup_stack = []


def _weighted_average_entry(positions: list[PaperPosition]) -> Decimal:
    total_volume = sum((position.volume for position in positions), Decimal("0"))
    if total_volume <= 0:
        raise ValueError("Scalp cycle positions have no positive volume.")
    return sum(
        (position.entry_price * position.volume for position in positions),
        Decimal("0"),
    ) / total_volume


class SMCAutoManager:
    """Quản lý và điều phối các worker SMCAutoEngine độc lập cho từng mã active."""

    def __init__(
        self,
        store: PaperStore,
        market_data: MT5MarketDataService,
        settings: Settings,
        executor: AutoPaperExecutor,
        active_symbols: list[str] | None = None,
    ) -> None:
        self.store = store
        self.market_data = market_data
        self.settings = settings
        self.executor = executor
        self.active_symbols = active_symbols or ["BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "EURJPYc"]
        self.engines: dict[str, SMCAutoEngine] = {}
        for sym in self.active_symbols:
            key = sym.strip()
            self.engines[key.casefold()] = SMCAutoEngine(
                store, market_data, settings, executor, symbol=key
            )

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
        return next(iter(self.engines.values())) if self.engines else None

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
        symbol: str | None = None,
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

    def set_bypass_daily_loss(self, bypass: bool, reset_capital: bool = False, symbol: str | None = None) -> Any:
        res = None
        for eng in self.engines.values():
            res = eng.set_bypass_daily_loss(bypass, reset_capital=reset_capital)
        return res

    def sync_from_db_if_changed(self) -> None:
        for engine in self.engines.values():
            if engine is not None:
                engine.sync_from_db_if_changed()

