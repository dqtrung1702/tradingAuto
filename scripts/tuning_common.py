"""Thành phần dùng chung cho bộ công cụ tinh chỉnh tham số SMC (Luồng 1 + Luồng 2) — Hybrid Multi-Timeframe (Cửa sổ 14 ngày / 2 tuần).

QUAN TRỌNG: các hằng số SL/TP/BE bên dưới PHẢN CHIẾU logic live trong
`app/smc_auto.py::_stop_price`, `_try_mss_entry`, `app/smc_risk.py` (BE 1.2R) và `app/live_trading.py` (be_offset).
Nếu sửa logic live thì phải sửa ở đây (và tăng BUILDER_VERSION để dataset tự rebuild).
"""

from __future__ import annotations

import json
import math
import os
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.configs import (  # noqa: E402
    BE_TRIGGER_RR,
    BUILDER_VERSION,
    DEFAULT_MIN_POOL_SCORE,
    DEFAULT_TUNING_WINDOW_DAYS as DEFAULT_WINDOW_DAYS,
    EFFECTIVE_BUFFER_CAP_ATR,
    HIGH_CONVICTION_L2_SCORE,
    L1_ALLOW_SFP_WITHOUT_MSS,
    L1_EXPIRE_RUNAWAY_ATR,
    L1_MAX_CHASE_ATR,
    L1_MAX_MSS_BODY_ATR,
    LIVE_SFP_TRIGGER,
    LIVE_SYMBOLS,
    MAX_COUNTER_EXT_POOL_SCORE,
    MAX_HOLD_BARS_15M as MAX_HOLD_BARS,
    MAX_OPPOSING_RR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    MIN_OPPOSING_RR,
    MIN_SWEEP_PENETRATION_ATR,
    PRIMARY_RR,
    RR_LEVELS,
    SPECIALIZED_15M_TUNING_WINDOW_DAYS,
    THICK_ZONE_CE_THRESHOLD_ATR,
    TUNING_RULES as RULES,
    get_risk_profile,
    get_symbol_profile,
    is_crypto_24_7,
    is_forex_l2_only_symbol,
    resolve_dynamic_sl_tp_bounds,
)

TUNING_DIR = ROOT / "data" / "tuning"
OHLCV_DIR = TUNING_DIR / "ohlcv"
DATASET_DIR = TUNING_DIR / "datasets"
JOURNAL_PATH = TUNING_DIR / "live_journal.jsonl"
PARAM_CHANGES_PATH = TUNING_DIR / "param_changes.jsonl"
RECOMMENDATIONS_PATH = TUNING_DIR / "recommendations.json"
REPORTS_DIR = ROOT / "reports"


def clean_symbol(symbol: str) -> str:
    return symbol.strip().upper()


def asset_spec(symbol: str) -> dict[str, float]:
    """Đọc trực tiếp Sàn/Trần SL, Sàn/Trần TP gốc (15m) & be_offset từ `app.configs.risk_profiles`."""
    return get_risk_profile(symbol).to_float_dict()


def timeframe_minutes(tf: str) -> int:
    t = tf.strip().lower()
    if t.endswith("min"):
        return int(t[:-3])
    if t.endswith("h"):
        return int(t[:-1]) * 60
    if t.endswith("d"):
        return int(t[:-1]) * 1440
    if t.endswith("m"):
        return int(t[:-1])
    raise ValueError(f"Không nhận diện được timeframe: {tf}")


def session_of(hour_utc: int) -> str:
    """Phiên theo giờ VN (GMT+7): Á 06-14, Âu 14-19, Mỹ 19-06 -> UTC: Á 23-07, Âu 07-12, Mỹ 12-23."""
    if hour_utc >= 23 or hour_utc < 7:
        return "asia"
    if hour_utc < 12:
        return "europe"
    return "us"


def sl_distance(
    symbol: str,
    side: str,
    entry: float,
    struct_extreme: float,
    atr_value: float,
    buffer_mult: float,
    hour_utc: int,
    trig_min: int | None = None,
    zone_edge: float | None = None,
    flow: str | None = None,
    regime_atr_15m: float | None = None,
    sl_min_override: float | None = None,
    sl_max_override: float | None = None,
    max_sl_atr_override: float | None = None,
) -> tuple[float, str]:
    """Khoảng cách SL đúng như live `_stop_price`. Trả (dist, bound) với bound ∈ floor|structure|cap.

    Khi truyền `trig_min` (ví dụ 5, 9, 15 trong Hybrid pipeline), hàm áp dụng đúng co giãn
    ATR động + `Rolling ATR_15m` + `sqrt(trig_min / 15)` (hoặc override 2 lớp SQLite -> `SymbolStrategyProfile`)
    và bảo vệ biên ngoài `zone_edge` cho Luồng 1 (`X1/L1/B1/J1`).
    """
    spec = asset_spec(symbol)
    is_l1 = (flow == "L1") if flow in ("L1", "L2") else (zone_edge is not None and math.isfinite(zone_edge))
    sprof = get_symbol_profile(symbol) if trig_min is not None else None
    pfx = "l1_" if is_l1 else "l2_"
    ov_buf_cap = getattr(sprof, f"{pfx}buffer_cap_atr", None) if sprof is not None else None
    ov_sl_min = sl_min_override if sl_min_override is not None else (getattr(sprof, f"{pfx}sl_min_dist", None) if sprof is not None else None)
    ov_sl_max = sl_max_override if sl_max_override is not None else (getattr(sprof, f"{pfx}sl_max_dist", None) if sprof is not None else None)
    ov_max_atr = max_sl_atr_override if max_sl_atr_override is not None else (getattr(sprof, f"{pfx}max_sl_atr", None) if sprof is not None else None)

    eff_buf_cap = float(ov_buf_cap) if ov_buf_cap is not None else EFFECTIVE_BUFFER_CAP_ATR
    local_buffer = min(atr_value * buffer_mult, atr_value * eff_buf_cap)
    stop = struct_extreme - local_buffer if side == "buy" else struct_extreme + local_buffer
    if zone_edge is not None and math.isfinite(zone_edge):
        zone_prot = zone_edge - local_buffer if side == "buy" else zone_edge + local_buffer
        stop = min(stop, zone_prot) if side == "buy" else max(stop, zone_prot)

    if trig_min is not None:
        max_tf_scale = round(min(1.15, max(0.75, math.sqrt(max(trig_min, 1) / 15.0))), 3)
        dyn_b = resolve_dynamic_sl_tp_bounds(
            symbol,
            sl_min_override=ov_sl_min,
            sl_max_override=ov_sl_max,
            max_tf_scale=max_tf_scale,
            regime_atr_15m=regime_atr_15m,
            current_price=entry,
        )
        if dyn_b["sl_min_override"] is not None:
            min_dist = max(float(dyn_b["sl_min_override"]), atr_value * spec["atr_floor_mult"])
        else:
            min_dist = max(float(dyn_b["abs_min_dist"]), min(float(dyn_b["min_dist"]), atr_value * spec["atr_floor_mult"]))
        max_dist = float(dyn_b["sl_max_dist"])
        if 14 <= hour_utc <= 21:
            max_dist *= 1.25
            min_dist = max(min_dist, min(max_dist * 0.35, atr_value * 0.95))
        eff_max_atr = float(ov_max_atr) if ov_max_atr is not None else (MAX_SL_ATR_L1 if is_l1 else MAX_SL_ATR_L2)
        atr_cap = atr_value * eff_max_atr
        max_dist = max(min_dist, min(max_dist, atr_cap))
    else:
        factor = 1.25 if 14 <= hour_utc <= 21 else 1.0
        min_dist = spec["min_dist"] * factor
        max_dist = spec["max_dist"] * factor

    if side == "buy":
        if stop >= entry:
            return min_dist, "floor"
        dist = entry - stop
    else:
        if stop <= entry:
            return min_dist, "floor"
        dist = stop - entry
    if dist < min_dist:
        return min_dist, "floor"
    if dist > max_dist:
        return max_dist, "cap"
    return dist, "structure"


def simulate_trade(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    idx: int,
    side: str,
    entry: float,
    sl_dist: float,
    rr: float,
    symbol: str,
    opposing_target: float | None = None,
    max_hold: int = MAX_HOLD_BARS,
    trig_min: int | None = None,
    spread: float = 0.0,
    slippage: float = 0.0,
    flow: str | None = None,
    tp_floor_override: float | None = None,
    tp_ceiling_override: float | None = None,
    regime_atr_15m: float | None = None,
) -> dict[str, Any]:
    """Mô phỏng 1 lệnh vào tại close nến idx (nến OHLCV của MT5 là giá Bid).
    Bảo thủ: trong cùng 1 nến SL được xét trước TP.

    Khi truyền `spread > 0` / `slippage > 0` (từ `SymbolRiskProfile`), mô phỏng đúng vật lý khớp lệnh thực chiến Exness Cent:
      - `BUY`: khớp tại `Ask + slippage = entry + spread + slippage`, thoát lệnh theo giá `Bid` (`highs`, `lows`, `closes`).
      - `SELL`: khớp tại `Bid - slippage = entry - slippage`, thoát lệnh theo giá `Ask` (`highs + spread`, `lows + spread`, `closes + spread`).
    """
    spec = asset_spec(symbol)
    tf_scale = (
        round(min(1.15, max(0.55, math.sqrt(max(trig_min, 1) / 15.0))), 3)
        if trig_min is not None
        else 1.0
    )
    sprof = get_symbol_profile(symbol) if (trig_min is not None and flow in ("L1", "L2")) else None
    pfx = "l1_" if flow == "L1" else "l2_"
    if tp_floor_override is not None and tp_ceiling_override is not None:
        tp_floor = float(tp_floor_override)
        tp_ceiling = float(tp_ceiling_override)
    else:
        ov_tpf = tp_floor_override if tp_floor_override is not None else (getattr(sprof, f"{pfx}tp_floor", None) if sprof is not None else None)
        ov_tpc = tp_ceiling_override if tp_ceiling_override is not None else (getattr(sprof, f"{pfx}tp_ceiling", None) if sprof is not None else None)
        dyn_tp = resolve_dynamic_sl_tp_bounds(
            symbol,
            tp_floor_override=ov_tpf,
            tp_ceiling_override=ov_tpc,
            tp_tf_scale=tf_scale,
            regime_atr_15m=regime_atr_15m,
            current_price=entry,
        )
        tp_floor = float(dyn_tp["tp_floor"])
        tp_ceiling = float(dyn_tp["tp_ceiling"])
    direction = 1.0 if side == "buy" else -1.0
    eff_spread = max(0.0, float(spread))
    eff_slip = max(0.0, float(slippage))
    fill_entry = (entry + eff_spread + eff_slip) if direction > 0 else (entry - eff_slip)
    exit_ask_shift = 0.0 if direction > 0 else eff_spread

    raw_tp_dist = sl_dist * rr
    if rr == PRIMARY_RR and opposing_target is not None and np.isfinite(opposing_target) and opposing_target > 0:
        opp_dist = direction * (float(opposing_target) - fill_entry)
        if opp_dist >= MIN_OPPOSING_RR * sl_dist:
            raw_tp_dist = min(opp_dist, MAX_OPPOSING_RR * sl_dist)
    tp_dist = min(max(raw_tp_dist, tp_floor), tp_ceiling)
    tp_price = fill_entry + direction * tp_dist
    sl_price = fill_entry - direction * sl_dist
    be_active = False
    mfe = 0.0
    mae = 0.0
    n = len(closes)
    last = min(n - 1, idx + max_hold)

    for j in range(idx + 1, last + 1):
        hi = float(highs[j]) + exit_ask_shift
        lo = float(lows[j]) + exit_ask_shift
        fav = (hi - fill_entry) if direction > 0 else (fill_entry - lo)
        adv = (fill_entry - lo) if direction > 0 else (hi - fill_entry)
        sl_hit = lo <= sl_price if direction > 0 else hi >= sl_price
        if sl_hit:
            mae = max(mae, adv)
            r = -1.0 if not be_active else (direction * (sl_price - fill_entry)) / sl_dist
            return {
                "outcome": "BE" if be_active else "LOSS",
                "r": r,
                "exit_idx": j,
                "hold_bars": j - idx,
                "mfe_r": mfe / sl_dist,
                "mae_r": mae / sl_dist,
            }
        mfe = max(mfe, fav)
        mae = max(mae, adv)
        tp_hit = hi >= tp_price if direction > 0 else lo <= tp_price
        if tp_hit:
            return {
                "outcome": "WIN",
                "r": tp_dist / sl_dist,
                "exit_idx": j,
                "hold_bars": j - idx,
                "mfe_r": mfe / sl_dist,
                "mae_r": mae / sl_dist,
            }
        if not be_active and fav >= BE_TRIGGER_RR * sl_dist:
            be_active = True
            sl_price = fill_entry + direction * spec["be_offset"]
            # Nhân quả trong cùng cây nến j: giá đóng cửa luôn xảy ra SAU đỉnh/đáy của nến j.
            # Nếu nến j vọt lên >= 1.2R (chưa chạm TP) rồi rút râu đóng ngược qua mức BE, vị thế chắc chắn đã cắn BE ngay trong nến j.
            close_j = float(closes[j]) + exit_ask_shift
            be_hit_same_bar = (close_j <= sl_price) if direction > 0 else (close_j >= sl_price)
            if be_hit_same_bar:
                r = (direction * (sl_price - fill_entry)) / sl_dist
                return {
                    "outcome": "BE",
                    "r": r,
                    "exit_idx": j,
                    "hold_bars": j - idx,
                    "mfe_r": mfe / sl_dist,
                    "mae_r": mae / sl_dist,
                }

    if idx + max_hold <= n - 1:
        close_exit = float(closes[last]) + exit_ask_shift
        r = direction * (close_exit - fill_entry) / sl_dist
        return {
            "outcome": "TIMEOUT",
            "r": r,
            "exit_idx": last,
            "hold_bars": last - idx,
            "mfe_r": mfe / sl_dist,
            "mae_r": mae / sl_dist,
        }
    return {"outcome": "OPEN", "r": 0.0, "exit_idx": -1, "hold_bars": 0, "mfe_r": mfe / sl_dist, "mae_r": mae / sl_dist}


def load_live_params(symbol: str) -> dict[str, Any]:
    """Đọc tham số SMC đang chạy từ SQLite (không cần server)."""
    from app.config import get_settings
    from app.paper_store import PaperStore

    settings = get_settings()
    store = PaperStore(Path(settings.paper_db_path))
    store.initialize()
    sprof = get_symbol_profile(symbol)
    if sprof is not None and not store.has_symbol_auto_state(symbol):
        l2_trig = sprof.l2_trigger_tf or sprof.trigger_tf
        l2_setup = sprof.l2_setup_tf or sprof.setup_tf
        l2_macro = sprof.l2_macro_tf or sprof.macro_tf
        return {
            "trigger_tf": str(sprof.trigger_tf),
            "setup_tf": str(sprof.setup_tf),
            "macro_tf": str(sprof.macro_tf),
            "displacement_mult": float(sprof.default_displacement_mult),
            "buffer_atr_mult": float(sprof.default_buffer_atr_mult),
            "swing_left": int(sprof.default_swing_left),
            "max_penetration_atr": float(sprof.default_max_penetration_atr),
            "min_wick_body_ratio": float(sprof.default_min_wick_body_ratio),
            "eqh_tolerance_atr": float(sprof.default_eqh_tolerance_atr),
            "l2_enabled": bool(sprof.enable_luong_2),
            "l2_trigger_tf": str(l2_trig),
            "l2_setup_tf": str(l2_setup),
            "l2_macro_tf": str(l2_macro),
            "l2_buffer_atr_mult": float(sprof.l2_default_buffer_atr_mult or sprof.default_buffer_atr_mult),
            "l2_swing_left": int(sprof.l2_default_swing_left or sprof.default_swing_left),
            "l2_min_penetration_atr": float(sprof.l2_default_min_penetration_atr or 0.025),
            "l2_primary_rr": float(getattr(sprof, "l2_default_primary_rr", None) or PRIMARY_RR),
            "l2_min_opposing_rr": float(getattr(sprof, "l2_default_min_opposing_rr", None) or MIN_OPPOSING_RR),
            "l2_max_opposing_rr": float(getattr(sprof, "l2_default_max_opposing_rr", None) or MAX_OPPOSING_RR),
            "l2_min_pool_score": sprof.l2_default_min_pool_score,
            "l2_allow_counter_setup": bool(sprof.allow_l2_counter_setup),
            "primary_rr": None,
            "max_chase_atr": None,
            "max_mss_body_atr": None,
            "l1_sl_min_dist": None,
            "l1_sl_max_dist": None,
            "l1_tp_floor": None,
            "l1_tp_ceiling": None,
            "l1_max_sl_atr": None,
            "l1_max_sl_chase_atr": None,
            "l1_ob_only": None,
            "l1_align_setup": None,
            "l1_london_ny_only": None,
            "l2_sl_min_dist": None,
            "l2_sl_max_dist": None,
            "l2_tp_floor": None,
            "l2_tp_ceiling": None,
            "l2_max_sl_atr": None,
            "l2_max_sl_chase_atr": None,
            "l2_exclude_htf_swing": None,
        }
    st = store.get_auto_state(symbol)
    return {
        "trigger_tf": str(st.trigger_tf),
        "setup_tf": str(st.setup_tf),
        "macro_tf": str(st.macro_tf),
        "displacement_mult": float(st.displacement_mult),
        "buffer_atr_mult": float(st.buffer_atr_mult),
        "swing_left": int(st.swing_left),
        "max_penetration_atr": float(getattr(st, "max_penetration_atr", 1.0)),
        "min_wick_body_ratio": float(getattr(st, "min_wick_body_ratio", 1.2)),
        "eqh_tolerance_atr": float(getattr(st, "eqh_tolerance_atr", 0.12)),
        "l2_enabled": bool(getattr(st, "l2_enabled", True)),
        "l2_trigger_tf": str(getattr(st, "l2_trigger_tf", st.trigger_tf)),
        "l2_setup_tf": str(getattr(st, "l2_setup_tf", st.setup_tf)),
        "l2_macro_tf": str(getattr(st, "l2_macro_tf", st.macro_tf)),
        "l2_buffer_atr_mult": float(getattr(st, "l2_buffer_atr_mult", st.buffer_atr_mult)),
        "l2_swing_left": int(getattr(st, "l2_swing_left", st.swing_left)),
        "l2_min_penetration_atr": float(getattr(st, "l2_min_penetration_atr", 0.025)),
        "l2_primary_rr": float(getattr(st, "l2_primary_rr", PRIMARY_RR)),
        "l2_min_opposing_rr": float(getattr(st, "l2_min_opposing_rr", MIN_OPPOSING_RR)),
        "l2_max_opposing_rr": float(getattr(st, "l2_max_opposing_rr", MAX_OPPOSING_RR)),
        "l2_min_pool_score": getattr(st, "l2_min_pool_score", None),
        "l2_allow_counter_setup": getattr(st, "l2_allow_counter_setup", None),
        "primary_rr": getattr(st, "primary_rr", None),
        "max_chase_atr": getattr(st, "max_chase_atr", None),
        "max_mss_body_atr": getattr(st, "max_mss_body_atr", None),
        "l1_sl_min_dist": getattr(st, "l1_sl_min_dist", None),
        "l1_sl_max_dist": getattr(st, "l1_sl_max_dist", None),
        "l1_tp_floor": getattr(st, "l1_tp_floor", None),
        "l1_tp_ceiling": getattr(st, "l1_tp_ceiling", None),
        "l1_max_sl_atr": getattr(st, "l1_max_sl_atr", None),
        "l1_max_sl_chase_atr": getattr(st, "l1_max_sl_chase_atr", None),
        "l1_ob_only": getattr(st, "l1_ob_only", None),
        "l1_align_setup": getattr(st, "l1_align_setup", None),
        "l1_london_ny_only": getattr(st, "l1_london_ny_only", None),
        "l2_sl_min_dist": getattr(st, "l2_sl_min_dist", None),
        "l2_sl_max_dist": getattr(st, "l2_sl_max_dist", None),
        "l2_tp_floor": getattr(st, "l2_tp_floor", None),
        "l2_tp_ceiling": getattr(st, "l2_tp_ceiling", None),
        "l2_max_sl_atr": getattr(st, "l2_max_sl_atr", None),
        "l2_max_sl_chase_atr": getattr(st, "l2_max_sl_chase_atr", None),
        "l2_exclude_htf_swing": getattr(st, "l2_exclude_htf_swing", None),
    }


def to_utc(df: pd.DataFrame) -> pd.DataFrame:
    out = df.assign(datetime=pd.to_datetime(df["datetime"], utc=True))
    return out.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)


def dataset_path(symbol: str) -> Path:
    return DATASET_DIR / f"{clean_symbol(symbol)}_signals.parquet"


def meta_path(symbol: str) -> Path:
    return DATASET_DIR / f"{clean_symbol(symbol)}_meta.json"


FLOW_TUNABLE_PARAMS_BY_POI: dict[str, tuple[str, ...]] = {
    "breaker_ob": ("displacement_mult", "swing_left"),
    "ifvg": ("displacement_mult", "swing_left"),
    "displacement_fvg": ("displacement_mult", "swing_left"),
    "ema_pullback": ("displacement_mult", "swing_left"),
    "range_breakout": ("displacement_mult", "swing_left"),
    "v_reversal_breakout": ("displacement_mult", "swing_left"),
    "liq_breakout": ("displacement_mult", "swing_left"),
    "liq_flip_retest": ("displacement_mult", "max_penetration_atr", "swing_left"),
    "sfp_sweep": ("max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr", "swing_left"),
    "swing_sweep_div": ("max_penetration_atr", "min_wick_body_ratio", "swing_left"),
}


def flow_dataset_path(flow_id: str) -> Path:
    return DATASET_DIR / f"FLOW_{flow_id.strip().upper()}_signals.parquet"


def flow_meta_path(flow_id: str) -> Path:
    return DATASET_DIR / f"FLOW_{flow_id.strip().upper()}_meta.json"


def specialized_flow_window_days(trigger_tf: str, base_days: int = DEFAULT_WINDOW_DAYS) -> int:
    """Cửa sổ đánh giá cho 9 luồng chuyên biệt: 14 ngày cho khung nhanh (<15m) và 28 ngày cho khung >=15m."""
    if base_days == DEFAULT_WINDOW_DAYS and timeframe_minutes(trigger_tf) >= 15:
        return int(SPECIALIZED_15M_TUNING_WINDOW_DAYS)
    return int(base_days)


def min_trading_days_for_window(window_days: int) -> float:
    base_min = float(RULES["min_trading_days"])
    if window_days <= DEFAULT_WINDOW_DAYS:
        return base_min
    return round(base_min * (float(window_days) / float(DEFAULT_WINDOW_DAYS)) * 0.95, 1)


def load_specialized_flow_configs(symbol: str | None = None) -> list[Any]:
    """Đọc cấu hình thực tế của 9 luồng chuyên biệt (`L8..L10`, `B3, B4, B6, B7`, `T1`, `U1`) qua bộ giải thống nhất."""
    from app.experimental_flows import (
        ExperimentalFlowConfig,
        resolve_effective_flow_configs,
    )

    target_cf = symbol.strip().casefold() if symbol else None
    out: list[ExperimentalFlowConfig] = []
    for cfg in resolve_effective_flow_configs():
        if target_cf is None or cfg.symbol.strip().casefold() == target_cf:
            out.append(cfg)
    return out


def flow_sl_tp_spec(
    cfg: Any,
    side: str,
    quote_entry: float,
    zone_lower: float,
    zone_upper: float,
    recent_low: float,
    recent_high: float,
    atr_value: float,
    hour_utc: int,
    *,
    is_sfp: bool = False,
    regime_atr_15m: float | None = None,
) -> tuple[float, str, float, float] | None:
    """Phản chiếu 1:1 `ExperimentalFlowRunner._compute_sl_tp` (kèm cổng `max_sl_chase_atr` & sàn/trần co giãn theo `Rolling ATR_15m`)."""
    if not math.isfinite(atr_value) or atr_value <= 0:
        return None
    eff_buf_cap = float(cfg.buffer_cap_atr) if cfg.buffer_cap_atr is not None else EFFECTIVE_BUFFER_CAP_ATR
    local_buffer = min(atr_value * float(cfg.buffer_atr_mult), atr_value * eff_buf_cap)
    zone_w = float(zone_upper) - float(zone_lower)
    if (not is_sfp) and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * atr_value:
        zone_anchor = 0.5 * (float(zone_lower) + float(zone_upper))
    else:
        zone_anchor = float(zone_lower) if side == "buy" else float(zone_upper)
    zone_prot = (zone_anchor - local_buffer) if side == "buy" else (zone_anchor + local_buffer)

    if side == "buy":
        stop = (recent_low - local_buffer) if is_sfp else min(recent_low - local_buffer, zone_prot)
        raw_dist = quote_entry - stop
    else:
        stop = (recent_high + local_buffer) if is_sfp else max(recent_high + local_buffer, zone_prot)
        raw_dist = stop - quote_entry

    chase_sl_cap = (
        float(cfg.max_sl_chase_atr)
        if cfg.max_sl_chase_atr is not None
        else (MAX_SL_CHASE_ATR_L2 if is_sfp else MAX_SL_CHASE_ATR_L1)
    )
    if raw_dist > chase_sl_cap * atr_value:
        return None

    tf_mins = timeframe_minutes(cfg.trigger_tf)
    max_tf_scale = round(min(1.15, max(0.75, math.sqrt(max(tf_mins, 1) / 15.0))), 3)
    tp_tf_scale = round(min(1.15, max(0.55, math.sqrt(max(tf_mins, 1) / 15.0))), 3)
    eff_max_sl_atr = (
        float(cfg.max_sl_atr)
        if cfg.max_sl_atr is not None
        else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
    )
    atr_sl_cap = atr_value * eff_max_sl_atr
    spec = asset_spec(cfg.symbol)
    dyn_b = resolve_dynamic_sl_tp_bounds(
        cfg.symbol,
        sl_min_override=cfg.sl_min_dist,
        sl_max_override=cfg.sl_max_dist,
        tp_floor_override=cfg.tp_floor,
        tp_ceiling_override=cfg.tp_ceiling,
        max_tf_scale=max_tf_scale,
        tp_tf_scale=tp_tf_scale,
        regime_atr_15m=regime_atr_15m,
        current_price=quote_entry,
    )
    if dyn_b["sl_min_override"] is not None:
        min_dist = max(float(dyn_b["sl_min_override"]), atr_value * spec["atr_floor_mult"])
    else:
        min_dist = max(float(dyn_b["abs_min_dist"]), min(float(dyn_b["min_dist"]), atr_value * spec["atr_floor_mult"]))
    max_dist = float(dyn_b["sl_max_dist"])
    if 14 <= hour_utc <= 21:
        max_dist *= 1.25
        min_dist = max(min_dist, min(max_dist * 0.35, atr_value * 0.95))
    max_dist = max(min_dist, min(max_dist, atr_sl_cap))

    if raw_dist <= 0 or raw_dist < min_dist:
        dist, bound = min_dist, "floor"
    elif raw_dist > max_dist:
        dist, bound = max_dist, "cap"
    else:
        dist, bound = raw_dist, "structure"

    tp_floor = float(dyn_b["tp_floor"])
    tp_ceiling = float(dyn_b["tp_ceiling"])
    return dist, bound, tp_floor, tp_ceiling


def read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    try:
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    except Exception:
        return []
    return rows
