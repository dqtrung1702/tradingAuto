"""Thành phần dùng chung cho bộ công cụ tinh chỉnh tham số SMC (Luồng 1 + Luồng 2) — Swing Intraday (Cửa sổ 14 ngày / 2 tuần).

QUAN TRỌNG: các hằng số SL/TP/BE bên dưới PHẢN CHIẾU logic live trong
`app/smc_auto.py::_stop_price`, `_try_mss_entry`, `app/smc_risk.py` (BE 1.2R) và `app/live_trading.py` (be_offset).
Nếu sửa logic live thì phải sửa ở đây (và tăng BUILDER_VERSION để dataset tự rebuild).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

LIVE_SYMBOLS = ("BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "EURJPYc")

TUNING_DIR = ROOT / "data" / "tuning"
OHLCV_DIR = TUNING_DIR / "ohlcv"
DATASET_DIR = TUNING_DIR / "datasets"
JOURNAL_PATH = TUNING_DIR / "live_journal.jsonl"
PARAM_CHANGES_PATH = TUNING_DIR / "param_changes.jsonl"
RECOMMENDATIONS_PATH = TUNING_DIR / "recommendations.json"
REPORTS_DIR = ROOT / "reports"

DEFAULT_WINDOW_DAYS = 14     # Chuẩn 2 tuần lịch (14 ngày cuốn chiếu cho Swing Intraday 15m/1h/4h)
BUILDER_VERSION = 6          # v6: Key Liquidity & Confluence Scoring + Nearest [1.5R, 2.5R] Opposing Draw TP
MAX_HOLD_BARS = 144          # 144 nến trigger 15m = 36 giờ cho Swing Intraday
RR_LEVELS = (1.5, 1.8, 2.5)
PRIMARY_RR = 1.8
MIN_OPPOSING_RR = 1.5        # _try_mss_entry: min_reward = 1.5R
MAX_OPPOSING_RR = 2.5        # _try_mss_entry: max_reward = 2.5R
BE_TRIGGER_RR = 1.2          # check_break_even_trigger: dời SL về hòa vốn khi đạt 1.2R
DEFAULT_MIN_POOL_SCORE = 2.5 # find_standalone_sfp_sweep: ngưỡng điểm hợp lưu Key Liquidity tối thiểu
LIVE_SFP_TRIGGER = (1.0, 1.5)   # Luồng 1: check_sfp_sweep_trigger đang hard-code (max_pen, min_wick)
EFFECTIVE_BUFFER_CAP_ATR = 0.6  # _stop_price: local_buffer = min(buffer, 0.6 * ATR)

# Quy tắc quyết định cứng (dùng chung cho báo cáo + prompt — chống đoán mò & chống overfit).
RULES = {
    "window_days": DEFAULT_WINDOW_DAYS,
    "min_trading_days": 9.0,      # >= 9.0 ngày giao dịch thực tế trong 2 tuần (~864 nến 15m cho FX/XAU, ~1344 cho BTC)
    "min_trades": 12,             # tối thiểu 12 lệnh Swing Intraday đóng trong 2 tuần
    "min_affected_trades": 3,     # tham số mới phải thực sự làm thay đổi >= 3 lệnh so với live
    "min_delta_exp_r": 0.12,      # kỳ vọng trung bình tăng >= +0.12R/lệnh
    "min_delta_sum_r": 1.5,       # tổng R ròng trong 2 tuần tăng >= +1.5R (cấm cắt lệnh làm tụt tổng R)
    "half_tolerance_r": 0.05,     # cả tuần đầu lẫn tuần sau không kém live quá 0.05R
    "min_better_days": 2,         # cải thiện trên ít nhất 2 ngày khác nhau VÀ ngày tốt > ngày xấu
    "cooldown_days": 3,           # không chỉnh lại cùng (symbol, param) trong vòng 3 ngày
    "max_changes_per_run": 1,     # tối đa 1 tham số / symbol / lần chạy
    "step_limit": {
        "displacement_mult": 0.2,
        "max_penetration_atr": 0.2,
        "min_wick_body_ratio": 0.3,
        "eqh_tolerance_atr": 0.04,
        "swing_left": 1,
    },
}


def clean_symbol(symbol: str) -> str:
    return symbol.strip().upper()


def is_crypto_24_7(symbol: str) -> bool:
    return any(k in symbol.upper() for k in ("BTC", "ETH", "SOL", "BNB", "XRP"))


def asset_spec(symbol: str) -> dict[str, float]:
    """Sàn/trần SL, sàn/trần TP và be_offset (Swing Intraday 15m/1h/4h) — đúng thứ tự nhánh với live."""
    s = symbol.upper()
    if "BTC" in s:
        return {"min_dist": 280.0, "max_dist": 850.0, "tp_floor": 450.0, "tp_ceiling": 1700.0, "be_offset": 25.0}
    if "XAU" in s or "GOLD" in s:
        return {"min_dist": 6.0, "max_dist": 18.0, "tp_floor": 10.0, "tp_ceiling": 36.0, "be_offset": 0.60}
    if "JPY" in s:
        return {"min_dist": 0.150, "max_dist": 0.450, "tp_floor": 0.220, "tp_ceiling": 0.900, "be_offset": 0.025}
    return {"min_dist": 0.00080, "max_dist": 0.00250, "tp_floor": 0.00120, "tp_ceiling": 0.00550, "be_offset": 0.00020}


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
) -> tuple[float, str]:
    """Khoảng cách SL đúng như live. Trả (dist, bound) với bound ∈ floor|structure|cap."""
    spec = asset_spec(symbol)
    factor = 1.25 if 14 <= hour_utc <= 21 else 1.0  # mở rộng phiên Mỹ như live
    min_dist = spec["min_dist"] * factor
    max_dist = spec["max_dist"] * factor
    local_buffer = min(atr_value * buffer_mult, atr_value * EFFECTIVE_BUFFER_CAP_ATR)
    stop = struct_extreme - local_buffer if side == "buy" else struct_extreme + local_buffer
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
) -> dict[str, Any]:
    """Mô phỏng 1 lệnh vào tại close nến idx. Bảo thủ: trong cùng 1 nến SL được xét trước TP.

    Nếu là mức PRIMARY_RR và có `opposing_target` (Opposing Liquidity Pool của Luồng 2) cách entry >= MIN_OPPOSING_RR (1.5R)
    đúng phía giao dịch, dùng `opposing_target` rồi kẹp [tp_floor, tp_ceiling] đúng như live `_try_mss_entry`.
    Break-even dời SL về `entry ± be_offset` khi giá thuận lợi >= BE_TRIGGER_RR (1.2R).
    """
    spec = asset_spec(symbol)
    direction = 1.0 if side == "buy" else -1.0
    raw_tp_dist = sl_dist * rr
    if rr == PRIMARY_RR and opposing_target is not None and np.isfinite(opposing_target) and opposing_target > 0:
        opp_dist = direction * (float(opposing_target) - entry)
        if opp_dist >= MIN_OPPOSING_RR * sl_dist:
            raw_tp_dist = min(opp_dist, MAX_OPPOSING_RR * sl_dist)
    tp_dist = min(max(raw_tp_dist, spec["tp_floor"]), spec["tp_ceiling"])
    tp_price = entry + direction * tp_dist
    sl_price = entry - direction * sl_dist
    be_active = False
    mfe = 0.0
    mae = 0.0
    n = len(closes)
    last = min(n - 1, idx + max_hold)

    for j in range(idx + 1, last + 1):
        hi, lo = float(highs[j]), float(lows[j])
        fav = (hi - entry) if direction > 0 else (entry - lo)
        adv = (entry - lo) if direction > 0 else (hi - entry)
        sl_hit = lo <= sl_price if direction > 0 else hi >= sl_price
        if sl_hit:
            mae = max(mae, adv)
            r = -1.0 if not be_active else (direction * (sl_price - entry)) / sl_dist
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
            sl_price = entry + direction * spec["be_offset"]

    if idx + max_hold <= n - 1:
        r = direction * (float(closes[last]) - entry) / sl_dist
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
    }


def to_utc(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["datetime"] = pd.to_datetime(out["datetime"], utc=True)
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
