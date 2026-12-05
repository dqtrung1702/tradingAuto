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
    MIN_OPPOSING_RR,
    MIN_SWEEP_PENETRATION_ATR,
    PRIMARY_RR,
    RR_LEVELS,
    THICK_ZONE_CE_THRESHOLD_ATR,
    TUNING_RULES as RULES,
    get_risk_profile,
    get_symbol_profile,
    is_crypto_24_7,
    is_forex_l2_only_symbol,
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
) -> tuple[float, str]:
    """Khoảng cách SL đúng như live `_stop_price`. Trả (dist, bound) với bound ∈ floor|structure|cap.

    Khi truyền `trig_min` (ví dụ 5, 9, 15 trong Hybrid pipeline), hàm áp dụng đúng co giãn
    ATR động + `sqrt(trig_min / 15)` (hoặc override chống quét râu khung nhỏ từ `SymbolStrategyProfile`)
    và bảo vệ biên ngoài `zone_edge` cho Luồng 1 (OB/FVG).
    """
    spec = asset_spec(symbol)
    is_l1 = (flow == "L1") if flow in ("L1", "L2") else (zone_edge is not None and math.isfinite(zone_edge))
    sprof = get_symbol_profile(symbol) if trig_min is not None else None
    pfx = "l1_" if is_l1 else "l2_"
    ov_buf_cap = getattr(sprof, f"{pfx}buffer_cap_atr", None) if sprof is not None else None
    ov_sl_min = getattr(sprof, f"{pfx}sl_min_dist", None) if sprof is not None else None
    ov_sl_max = getattr(sprof, f"{pfx}sl_max_dist", None) if sprof is not None else None
    ov_max_atr = getattr(sprof, f"{pfx}max_sl_atr", None) if sprof is not None else None

    eff_buf_cap = float(ov_buf_cap) if ov_buf_cap is not None else EFFECTIVE_BUFFER_CAP_ATR
    local_buffer = min(atr_value * buffer_mult, atr_value * eff_buf_cap)
    stop = struct_extreme - local_buffer if side == "buy" else struct_extreme + local_buffer
    if zone_edge is not None and math.isfinite(zone_edge):
        zone_prot = zone_edge - local_buffer if side == "buy" else zone_edge + local_buffer
        stop = min(stop, zone_prot) if side == "buy" else max(stop, zone_prot)

    if trig_min is not None:
        max_tf_scale = round(min(1.15, max(0.75, math.sqrt(max(trig_min, 1) / 15.0))), 3)
        if ov_sl_min is not None:
            min_dist = max(float(ov_sl_min), atr_value * spec["atr_floor_mult"])
        else:
            min_dist = max(spec["abs_min_dist"], min(spec["min_dist"], atr_value * spec["atr_floor_mult"]))
        max_dist = float(ov_sl_max) if ov_sl_max is not None else (spec["max_dist"] * max_tf_scale)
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
    ov_tpf = getattr(sprof, f"{pfx}tp_floor", None) if sprof is not None else None
    ov_tpc = getattr(sprof, f"{pfx}tp_ceiling", None) if sprof is not None else None
    tp_floor = float(ov_tpf) if ov_tpf is not None else (spec["tp_floor"] * tf_scale)
    tp_ceiling = float(ov_tpc) if ov_tpc is not None else (spec["tp_ceiling"] * tf_scale)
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
    }


def to_utc(df: pd.DataFrame) -> pd.DataFrame:
    out = df.assign(datetime=pd.to_datetime(df["datetime"], utc=True))
    return out.sort_values("datetime").drop_duplicates("datetime").reset_index(drop=True)


def dataset_path(symbol: str) -> Path:
    return DATASET_DIR / f"{clean_symbol(symbol)}_signals.parquet"


def meta_path(symbol: str) -> Path:
    return DATASET_DIR / f"{clean_symbol(symbol)}_meta.json"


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
