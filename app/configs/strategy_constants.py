from __future__ import annotations

from typing import Any

BUILDER_VERSION: int = 33

L1_POI_STACK_SIZE: int = 3
L1_MAX_PRIOR_TOUCHES: int = 2
L1_REJECT_DEEP_MITIGATED: bool = False
L1_DISCOUNT_PULLBACK_CAP: float = 0.55
L1_MAX_CHASE_ATR: float = 3.5
L1_EXPIRE_RUNAWAY_ATR: float = 4.5
L1_RETEST_BREATHING_ATR: float = 0.35
L1_SFP_NEAR_POI_ATR: float = 0.60
LIVE_SFP_TRIGGER: tuple[float, float] = (1.0, 1.5)
L1_ALLOW_SFP_WITHOUT_MSS: bool = False
L1_MAX_MSS_BODY_ATR: float = 1.65

ENABLE_LUONG_2: bool = True
FLOW_PAPER_INITIAL_BALANCE: float = 40.0
L2_PAPER_MODE: bool = True
L2_PAPER_INITIAL_BALANCE: float = FLOW_PAPER_INITIAL_BALANCE
MIN_SWEEP_PENETRATION_ATR: float = 0.025
MAX_COUNTER_EXT_POOL_SCORE: float = 3.15
DEFAULT_MIN_POOL_SCORE: float = 2.5
HIGH_CONVICTION_L2_SCORE: float = 3.4
MIN_OPPOSING_RR: float = 1.3
MAX_OPPOSING_RR: float = 2.0
PRIMARY_RR: float = 1.6
RR_LEVELS: tuple[float, ...] = (1.5, 1.6, 2.0)

DEAD_ROLLOVER_START_HOUR_UTC: int = 21
DEAD_ROLLOVER_END_HOUR_UTC: int = 0
DEAD_ROLLOVER_END_MINUTE_UTC: int = 30
LONDON_NY_SESSION_START_HOUR_UTC: int = 6
LONDON_NY_SESSION_END_HOUR_UTC: int = 20
BTC_SAME_SIDE_SL_COOLDOWN_HOURS: float = 0.0

TIMEFRAME_PRESETS: dict[str, dict[str, str]] = {
    "3m_9m_1h": {
        "label": "3m - 9m - 1h (Medium Scalp - Mặc định)",
        "trigger": "3min",
        "setup": "9min",
        "macro": "1h",
    },
    "3m_9m_45m": {
        "label": "3m - 9m - 45m (Fast Intraday Scalp)",
        "trigger": "3min",
        "setup": "9min",
        "macro": "45min",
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
    "5m_1h_4h": {
        "label": "5m - 1h - 4h (BTC Fast Retest)",
        "trigger": "5min",
        "setup": "1h",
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
    "15m_1h_2h": {
        "label": "15m - 1h - 2h (Intraday Swing)",
        "trigger": "15min",
        "setup": "1h",
        "macro": "2h",
    },
    "15m_1h_4h": {
        "label": "15m - 1h - 4h (Swing Trend)",
        "trigger": "15min",
        "setup": "1h",
        "macro": "4h",
    },
    "30m_1h_4h": {
        "label": "30m - 1h - 4h (Swing Mean-Reversion)",
        "trigger": "30min",
        "setup": "1h",
        "macro": "4h",
    },
    "1h_4h_1d": {
        "label": "1h - 4h - 1d (Macro Swing)",
        "trigger": "1h",
        "setup": "4h",
        "macro": "1d",
    },
    "custom": {
        "label": "Tùy chỉnh (Custom)",
        "trigger": "3min",
        "setup": "9min",
        "macro": "1h",
    },
}

DEFAULT_TUNING_WINDOW_DAYS: int = 14
SPECIALIZED_15M_TUNING_WINDOW_DAYS: int = 28
MAX_HOLD_BARS_15M: int = 144

TUNING_RULES: dict[str, Any] = {
    "window_days": DEFAULT_TUNING_WINDOW_DAYS,
    "min_trading_days": 9.0,
    "min_trades": 12,
    "min_flow_trades": 8,
    "min_affected_trades": 3,
    "min_delta_exp_r": 0.12,
    "min_delta_flow_exp_r": 0.15,
    "min_delta_sum_r": 1.5,
    "half_tolerance_r": 0.05,
    "min_better_days": 2,
    "cooldown_days": 3,
    "max_changes_per_flow": 1,
    "max_changes_per_run": 2,
    "block_creeping_sl_candidates": True,
    "enable_sl_decay_recovery": True,
    "decay_recovery_min_delta_sum_r": 0.75,
    "decay_recovery_min_delta_exp_r": 0.05,
    "decay_recovery_min_delta_flow_exp_r": 0.08,
    "decay_recovery_min_specialized_delta_exp_r": 0.06,
    "decay_recovery_min_affected_trades": 2,
    "decay_recovery_min_tail_sl_drop_pct": 15.0,
    "decay_recovery_min_h2_gain_r": 0.08,
    "decay_recovery_max_h1_drop_r": 0.15,
    "decay_recovery_min_oos_exp_gain_r": 0.10,
    "decay_recovery_min_oos_sum_gain_r": 0.60,
    "step_limit": {
        "displacement_mult": 0.2,
        "max_penetration_atr": 0.2,
        "min_wick_body_ratio": 0.3,
        "eqh_tolerance_atr": 0.04,
        "swing_left": 1,
    },
}
