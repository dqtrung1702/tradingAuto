from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from .config import DEFAULT_TIMEFRAMES, Settings
from .indicators import (
    atr,
    ema,
    fractals,
    macd,
    resample_ticks,
    rolling_percentile,
    rsi,
    zigzag,
)
from .models import (
    AnalysisSnapshot,
    BreakoutSignal,
    Candle,
    DivergenceSignal,
    FibLevel,
    LiquidityPool,
    LiquidityState,
    PlanKey,
    ReactionInfo,
    ReversalSignal,
    SweepNote,
    StrongLevel,
    Zone,
)
from . import liquidity_context

logger = logging.getLogger(__name__)

# Giới hạn số nến gửi ra payload; đặt rất cao để không chặn hiển thị
PAYLOAD_CANDLE_LIMIT = 1_000_000

DEFAULT_FRACTAL_WINDOW = 2
DEFAULT_ZIGZAG_DEPTH = 12
DEFAULT_ZIGZAG_DEVIATION = 0.0015
DEFAULT_ATR_PERIOD = 14
DEFAULT_ATR_BUFFER_MULT = 0.3
DEFAULT_ATR_PERCENTILE = 0.3
DEFAULT_EMA_FAST = 50
DEFAULT_EMA_SLOW = 200
DEFAULT_FIB_RETRACEMENTS = [0.382, 0.5, 0.618, 0.786]
DEFAULT_FIB_EXTENSIONS = [1.272, 1.414, 1.618, 2.0]
DEFAULT_SWEEP_BUFFER_ATR = 0.3
DEFAULT_TOUCH_TOLERANCE_RATIO = 0.001


def _prepare_timeframes(df_ticks: pd.DataFrame, settings: Settings) -> Dict[str, pd.DataFrame]:
    frames: Dict[str, pd.DataFrame] = {}
    tf_set = set(getattr(settings, "resample_timeframes", DEFAULT_TIMEFRAMES))
    tf_set.update({"1h", "4h", "1M"})  # bắt buộc để xác định bias H1/H4 + monthly trend
    for tf in sorted(tf_set, key=_tf_sort_key):
        res = resample_ticks(df_ticks, tf)
        if res.empty:
            frames[tf] = res
            continue
        res["atr"] = atr(res[["high", "low", "close"]], getattr(settings, "atr_period", DEFAULT_ATR_PERIOD))
        res["ema_fast"] = ema(res["close"], getattr(settings, "ema_fast", DEFAULT_EMA_FAST))
        res["ema_slow"] = ema(res["close"], getattr(settings, "ema_slow", DEFAULT_EMA_SLOW))
        res["rsi"] = rsi(res["close"])
        macd_line, macd_signal, macd_hist = macd(res["close"])
        res["macd"] = macd_line
        res["macd_signal"] = macd_signal
        res["macd_hist"] = macd_hist
        frames[tf] = res
    return frames


def _enrich_frames(raw_frames: Dict[str, pd.DataFrame], settings: Settings) -> Dict[str, pd.DataFrame]:
    """Bổ sung ATR/EMA/RSI/MACD cho khung đã resample sẵn."""
    frames: Dict[str, pd.DataFrame] = {}
    for tf, res in raw_frames.items():
        if res is None or res.empty:
            frames[tf] = pd.DataFrame()
            continue
        res = res.copy()
        if "datetime" in res.columns:
            res["datetime"] = pd.to_datetime(res["datetime"], utc=True, errors="coerce")
        res = res.dropna(subset=["datetime"])
        res = res.sort_values("datetime")
        res["atr"] = atr(res[["high", "low", "close"]], getattr(settings, "atr_period", DEFAULT_ATR_PERIOD))
        res["ema_fast"] = ema(res["close"], getattr(settings, "ema_fast", DEFAULT_EMA_FAST))
        res["ema_slow"] = ema(res["close"], getattr(settings, "ema_slow", DEFAULT_EMA_SLOW))
        res["rsi"] = rsi(res["close"])
        macd_line, macd_signal, macd_hist = macd(res["close"])
        res["macd"] = macd_line
        res["macd_signal"] = macd_signal
        res["macd_hist"] = macd_hist
        frames[tf] = res
    return frames


def _tf_sort_key(tf: str) -> int:
    order = ["9min", "20min", "45min", "1h", "4h", "6h", "1d", "1day", "1D", "D", "1w", "W", "1M"]
    try:
        return order.index(tf)
    except ValueError:
        return len(order)


def _detect_trend(df: pd.DataFrame, settings: Settings) -> str:
    ema_fast = getattr(settings, "ema_fast", DEFAULT_EMA_FAST)
    ema_slow = getattr(settings, "ema_slow", DEFAULT_EMA_SLOW)
    if df.empty or len(df) < max(ema_fast, ema_slow):
        return "neutral"
    ema_fast_last = df["ema_fast"].iloc[-1]
    ema_slow_last = df["ema_slow"].iloc[-1]
    ema_bias = "bull" if ema_fast_last > ema_slow_last else "bear" if ema_fast_last < ema_slow_last else "neutral"
    swings = _compute_swings(df, settings)
    structure = _structure_bias(swings)
    if structure == ema_bias:
        return ema_bias
    if ema_bias != "neutral":
        return ema_bias
    return structure


def _structure_bias(swings: List[Tuple[int, float, str]]) -> str:
    highs = [s for s in swings if s[2] == "high"]
    lows = [s for s in swings if s[2] == "low"]
    if len(highs) >= 2 and len(lows) >= 2:
        hh = highs[-1][1] > highs[-2][1]
        ll = lows[-1][1] < lows[-2][1]
        hl = lows[-1][1] > lows[-2][1]
        lh = highs[-1][1] < highs[-2][1]
        if hh and hl:
            return "bull"
        if ll and lh:
            return "bear"
    return "neutral"


def _compute_swings(df: pd.DataFrame, settings: Settings) -> List[Tuple[int, float, str]]:
    if df.empty:
        return []
    fr = fractals(df, window=getattr(settings, "fractal_window", DEFAULT_FRACTAL_WINDOW))
    swings: List[Tuple[int, float, str]] = []
    for idx, flag in fr[fr["fractal_high"]].iterrows():
        price = df.loc[idx, "high"]
        swings.append((idx, float(price), "high"))
    for idx, flag in fr[fr["fractal_low"]].iterrows():
        price = df.loc[idx, "low"]
        swings.append((idx, float(price), "low"))
    zz = zigzag(
        df,
        depth=getattr(settings, "zigzag_depth", DEFAULT_ZIGZAG_DEPTH),
        deviation=getattr(settings, "zigzag_deviation", DEFAULT_ZIGZAG_DEVIATION),
    )
    swings.extend(zz)
    # dedup theo index, ưu tiên zigzag
    swings = sorted(swings, key=lambda x: (x[0], 0 if x in zz else 1))
    merged: Dict[int, Tuple[int, float, str]] = {}
    for idx, price, side in swings:
        merged[idx] = (idx, price, side)
    deduped = sorted(merged.values(), key=lambda x: x[0])
    return deduped


def _swing_zone(price: float, side: str, atr_val: float, settings: Settings, *, timeframe: str) -> Zone:
    touch_tol = getattr(settings, "touch_tolerance_ratio", DEFAULT_TOUCH_TOLERANCE_RATIO)
    atr_mult = getattr(settings, "atr_buffer_mult", DEFAULT_ATR_BUFFER_MULT)
    buffer = max(atr_val, price * touch_tol) * atr_mult
    lower = price - buffer
    upper = price + buffer
    bias = "sell" if side == "high" else "buy"
    label = "Điểm xoay đỉnh" if side == "high" else "Điểm xoay đáy"
    return Zone(
        lower=lower,
        upper=upper,
        kind="swing",
        bias=bias,
        trend="neutral",
        timeframe=timeframe,
        label=label,
        reason=f"Điểm xoay {('đỉnh' if side == 'high' else 'đáy')} (thanh khoản) ± {atr_mult:.2f} ATR",
        strength=1.0,
    )


def _accumulation_zones(df: pd.DataFrame, settings: Settings, timeframe: str) -> List[Zone]:
    if df.empty or "atr" not in df.columns:
        return []
    window = df.tail(120).reset_index(drop=True)
    if len(window) < 10:
        return []
    atr_threshold = rolling_percentile(
        window["atr"], getattr(settings, "atr_percentile", DEFAULT_ATR_PERCENTILE)
    )
    tick_threshold = window["tick_count"].median() if "tick_count" in window.columns else 0
    mask = (window["atr"] <= atr_threshold) & (window.get("tick_count", 0) >= tick_threshold)
    ranges = _mask_to_ranges(mask)
    recent_high = window["high"].max()
    recent_low = window["low"].min()
    span = max(recent_high - recent_low, 1e-9)
    zones: List[Zone] = []
    for start_idx, end_idx in ranges:
        if end_idx - start_idx < 2:
            continue
        segment = window.iloc[start_idx : end_idx + 1]
        lower = float(segment["low"].min())
        upper = float(segment["high"].max())
        mid_pos = (upper - recent_low) / span
        is_distribution = mid_pos >= 0.7  # vùng cao gần đỉnh range → phân phối
        label = "Vùng phân phối" if is_distribution else "Range tích luỹ"
        reason = (
            "Vùng giá đi ngang gần đỉnh, có thể phân phối/chốt lời"
            if is_distribution
            else "ATR thấp + tick cao → tích luỹ/hấp thụ"
        )
        zones.append(
            Zone(
                lower=lower,
                upper=upper,
                kind="accumulation" if not is_distribution else "distribution",
                bias="neutral",
                trend="sideways",
                timeframe=timeframe,
                label=label,
                reason=reason,
                strength=0.8 if not is_distribution else 0.9,
            )
        )
    return zones


def _mask_to_ranges(mask: pd.Series) -> List[Tuple[int, int]]:
    ranges: List[Tuple[int, int]] = []
    start: Optional[int] = None
    for idx, val in mask.reset_index(drop=True).items():
        if val and start is None:
            start = idx
        if (not val) and start is not None:
            ranges.append((start, idx - 1))
            start = None
    if start is not None:
        ranges.append((start, len(mask) - 1))
    return ranges


def _sweep_zones(swings: List[Tuple[int, float, str]], df: pd.DataFrame, settings: Settings, timeframe: str) -> List[Zone]:
    if not swings or df.empty:
        return []
    last_atr = float(df["atr"].iloc[-1]) if "atr" in df.columns else 0.0
    zones: List[Zone] = []
    high_swings = [s for s in swings if s[2] == "high"]
    low_swings = [s for s in swings if s[2] == "low"]
    touch_tol = getattr(settings, "touch_tolerance_ratio", DEFAULT_TOUCH_TOLERANCE_RATIO)
    sweep_mult = getattr(settings, "sweep_buffer_atr", DEFAULT_SWEEP_BUFFER_ATR)
    if high_swings:
        idx, price, _ = high_swings[-1]
        buffer = max(last_atr, price * touch_tol) * sweep_mult
        zones.append(
            Zone(
                lower=price - buffer,
                upper=price + buffer,
                kind="sweep",
                bias="sell",
                trend="neutral",
                timeframe=timeframe,
                label="Cây quét đỉnh",
                reason="Đỉnh swing gần nhất + đệm ATR",
                strength=1.1,
            )
        )
    if low_swings:
        idx, price, _ = low_swings[-1]
        buffer = max(last_atr, price * touch_tol) * sweep_mult
        zones.append(
            Zone(
                lower=price - buffer,
                upper=price + buffer,
                kind="sweep",
                bias="buy",
                trend="neutral",
                timeframe=timeframe,
                label="Cây quét đáy",
                reason="Đáy swing gần nhất + đệm ATR",
                strength=1.1,
            )
        )
    return zones


def _fib_levels(df: pd.DataFrame, swings: List[Tuple[int, float, str]], settings: Settings) -> Tuple[List[FibLevel], Optional[Tuple[float, float, str]]]:
    if len(swings) < 2 or df.empty:
        return [], None
    last_high = max((s for s in swings if s[2] == "high"), key=lambda x: x[0], default=None)
    last_low = max((s for s in swings if s[2] == "low"), key=lambda x: x[0], default=None)
    if not last_high or not last_low:
        return [], None
    direction = "up" if last_high[0] > last_low[0] else "down"
    start_price = last_low[1] if direction == "up" else last_high[1]
    end_price = last_high[1] if direction == "up" else last_low[1]
    leg = end_price - start_price
    fibs: List[FibLevel] = []
    for r in getattr(settings, "fib_retracements", DEFAULT_FIB_RETRACEMENTS):
        if direction == "up":
            price = end_price - leg * r
        else:
            price = end_price + abs(leg) * r
        reason = _fib_reason("Hồi quy", float(price), direction)
        fibs.append(FibLevel(label=f"{r*100:.1f}%", level=r, price=float(price), kind="Hồi quy", reason=reason))
    for ext in getattr(settings, "fib_extensions", DEFAULT_FIB_EXTENSIONS):
        if direction == "up":
            price = start_price + leg * ext
        else:
            price = start_price - abs(leg) * ext
        reason = _fib_reason("Mở rộng", float(price), direction)
        fibs.append(FibLevel(label=f"{ext*100:.1f}%", level=ext, price=float(price), kind="Mở rộng", reason=reason))
    swing_range = (start_price, end_price, direction)
    return fibs, swing_range


def _weekly_fib_levels(
    frames: Dict[str, pd.DataFrame],
    settings: Settings,
    *,
    last_price: Optional[float] = None,
) -> List[FibLevel]:
    """Tính Fib từ leg tuần gần nhất (dựa trên khung 1D)."""
    df = frames.get("1d", pd.DataFrame())
    if df.empty:
        return []
    df = df.tail(120)  # giới hạn tính toán
    swings = _compute_swings(df, settings)
    fibs, swing_range = _fib_levels(df, swings, settings)
    weekly: List[FibLevel] = []
    if not fibs or not swing_range:
        return weekly
    # Chỉ giữ retracement chính; bỏ bớt extension để đỡ rối
    for f in fibs:
        if f.kind == "Mở rộng":
            continue
        label = f"Fibo tuần {f.label}"
        reason = f.reason or _fib_reason(f.kind, f.price, swing_range[2])
        weekly.append(FibLevel(label=label, level=f.level, price=f.price, kind=f.kind, reason=reason))
    return weekly


def _nearest_strong_levels(zones: List[Zone], last_price: Optional[float], ref_time: Optional[pd.Timestamp]) -> List[StrongLevel]:
    """Chọn vùng hỗ trợ/kháng cự gần giá nhất để đánh dấu."""
    if last_price is None or not zones:
        return []
    def _distance(z: Zone) -> float:
        if last_price < z.lower:
            return z.lower - last_price
        if last_price > z.upper:
            return last_price - z.upper
        return 0.0

    def _pick(side: str) -> Optional[StrongLevel]:
        if side == "support":
            pref = [z for z in zones if z.upper <= last_price and z.bias in ("buy", "neutral")]
            if not pref:
                pref = [z for z in zones if z.upper <= last_price]  # chỉ lấy vùng phía dưới
        else:
            pref = [z for z in zones if z.lower >= last_price and z.bias in ("sell", "neutral")]
            if not pref:
                pref = [z for z in zones if z.lower >= last_price]  # chỉ lấy vùng phía trên
        if not pref:
            return None  # không có vùng phù hợp trên/dưới
        best = min(pref, key=_distance)
        # nếu giá nằm trong vùng, dùng mid; nếu không, dùng biên gần nhất
        if best.lower <= last_price <= best.upper:
            price = (best.lower + best.upper) / 2
        else:
            price = best.upper if side == "support" else best.lower
        lbl = best.label or best.kind
        return StrongLevel(
            direction=side,
            price=float(price),
            label=lbl,
            time=ref_time.to_pydatetime() if ref_time is not None else None,
            kind=best.kind,
        )

    res: List[StrongLevel] = []
    sup = _pick("support")
    resi = _pick("resistance")
    if sup:
        res.append(sup)
    if resi:
        res.append(resi)
    return res


def _reaction_flags(
    df: pd.DataFrame,
    zones: List[Zone],
    settings: Settings,
    *,
    timeframe: Optional[str] = None,
    last_reversals: Optional[List[ReversalSignal]] = None,
    divergences: Optional[List[DivergenceSignal]] = None,
) -> Tuple[Dict[str, bool], Optional[ReactionInfo]]:
    """Đánh dấu các tín hiệu phản ứng vùng gần giá (dùng cho gợi ý quan sát)."""
    def _tf_to_minutes(tf: Optional[str]) -> Optional[int]:
        if not tf:
            return None
        tf = tf.strip().lower()
        if tf.endswith("min"):
            try:
                return int(tf.replace("min", ""))
            except Exception:
                return None
        if tf.endswith("h"):
            try:
                return int(tf.replace("h", "")) * 60
            except Exception:
                return None
        if tf in {"1d", "1day", "d"}:
            return 1440
        if tf in {"1w", "w", "1week"}:
            return 10080
        return None

    def _is_active_session(ts: pd.Timestamp) -> bool:
        """Giảm tín hiệu khi ngoài giờ thanh khoản. Giả định phiên chính 06:00–20:00 UTC (có thể chỉnh)."""
        try:
            hour = ts.tz_convert("UTC").hour if ts.tzinfo else ts.hour
        except Exception:
            return True
        return 6 <= hour <= 20

    flags = {
        "wick_touch": False,
        "sweep_reject": False,
        "structure_flip": False,
        "range_contraction": False,
        "compression": False,
        "volume_spike": False,
        "volume_fade": False,
        "structure_break": False,
        "trend_align": False,
        "trend_counter": False,
        "volume_reject": False,
        "failed_break": False,
        "reversal_signal": False,
        "retest_success": False,
        "retest_fail": False,
        "bos_volume": False,
        "time_in_zone": False,
        "confluence": False,
        "strong_close": False,
        "displacement": False,
        "divergence_signal": False,
        "session_active": True,
    }
    if df.empty or not zones or "close" not in df.columns:
        return flags, None
    last_close = float(df["close"].iloc[-1])
    atr_val = float(df["atr"].iloc[-1]) if "atr" in df.columns else None
    tol = (atr_val or 0) * 0.3
    tf_minutes = _tf_to_minutes(timeframe) or 20
    window_size = 60 if tf_minutes >= 60 else 40 if tf_minutes >= 30 else 25
    ts_last = pd.to_datetime(df["datetime"].iloc[-1]) if "datetime" in df.columns else None
    session_active = _is_active_session(ts_last) if ts_last is not None else True
    flags["session_active"] = session_active
    # chọn vùng gần giá trong 2 ATR
    near_zones = []
    for z in zones:
        dist = min(abs(z.lower - last_close), abs(z.upper - last_close))
        if atr_val and dist > atr_val * 2.0:
            continue
        near_zones.append((dist, z))
    near_zones = [z for _, z in sorted(near_zones, key=lambda x: x[0])]
    if not near_zones:
        return flags, None
    target = near_zones[0]
    window = df.tail(window_size).reset_index(drop=True)
    price_in_zone = target.lower - tol <= last_close <= target.upper + tol
    for z in near_zones:
        # wick touch
        for _, row in window.tail(3).iterrows():
            o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
            body = max(abs(c - o), 1e-9)
            upper = h - max(o, c)
            lower = min(o, c) - l
            touch = (h >= z.lower - tol and l <= z.upper + tol)
            if touch and (upper > body * 2 or lower > body * 2):
                flags["wick_touch"] = True
            # sweep then close back
            if (l < z.lower - tol and c > z.lower) or (h > z.upper + tol and c < z.upper):
                flags["sweep_reject"] = True
            # strong close theo bias (thân >=50% range, đóng thuận bias)
            rng = max(h - l, 1e-9)
            body_ratio = abs(c - o) / rng
            if body_ratio >= 0.5:
                if target.bias == "buy" and c >= o and c >= z.lower - tol:
                    flags["strong_close"] = True
                if target.bias == "sell" and c <= o and c <= z.upper + tol:
                    flags["strong_close"] = True
        # structure flip (thô): 3 close tăng dần (bull flip) hoặc giảm dần (bear flip) sau khi chạm
        closes = window["close"].tail(4).reset_index(drop=True)
        if len(closes) >= 3:
            if closes.iloc[-1] > closes.iloc[-2] > closes.iloc[-3]:
                flags["structure_flip"] = True
            if closes.iloc[-1] < closes.iloc[-2] < closes.iloc[-3]:
                flags["structure_flip"] = True
        # range contraction
        rng = (window["high"] - window["low"]).fillna(0)
        if len(rng) >= 8:
            if rng.tail(4).mean() < rng.tail(10).mean() * 0.7:
                flags["range_contraction"] = True
        # Độ nén: ATR hiện tại thấp hơn median lịch sử, range ngắn
        if "atr" in df.columns:
            atr_now = float(df["atr"].iloc[-1]) if not df["atr"].empty else 0.0
            atr_med = float(df["atr"].tail(80).median()) if len(df["atr"]) else 0.0
            if atr_now > 0 and atr_med > 0 and atr_now / atr_med < 0.5:
                flags["compression"] = True
            if len(rng) >= 10:
                mean_recent = float(rng.tail(10).mean())
                mean_base = float(rng.tail(60).mean())
                if mean_base > 0 and mean_recent / mean_base < 0.6:
                    flags["compression"] = True
        # Volume spike rồi hạ nhiệt (fade)
        if "tick_count" in window.columns and not window["tick_count"].empty:
            med_tick = window["tick_count"].median()
            max_recent = window["tick_count"].tail(5).max()
            last_tick = float(window["tick_count"].iloc[-1])
            if med_tick > 0 and max_recent >= med_tick * 1.5 and last_tick <= med_tick * 0.9:
                flags["volume_fade"] = True
        # Phá đáy/đỉnh nhịp trước (structure break vi mô)
        if len(window) >= 6:
            closes = window["close"].reset_index(drop=True)
            prev_range = closes.iloc[:-1]
            last_close = float(closes.iloc[-1])
            prev_min = float(prev_range.min())
            prev_max = float(prev_range.max())
            if last_close < prev_min:
                flags["structure_break"] = True
            if last_close > prev_max:
                flags["structure_break"] = True
        # EMA trend align / counter
        if "ema_fast" in df.columns and "ema_slow" in df.columns and not df["ema_fast"].empty:
            ema_fast = float(df["ema_fast"].iloc[-1])
            ema_slow = float(df["ema_slow"].iloc[-1])
            trend = "bull" if ema_fast > ema_slow else "bear" if ema_fast < ema_slow else "neutral"
            slope = (ema_fast - ema_slow) / max(abs(last_close), 1e-6)
            slope_ok = abs(slope) >= 0.001  # ~0.1% chênh lệch
            if trend == "bull" and target.bias == "buy":
                flags["trend_align"] = slope_ok
            elif trend == "bear" and target.bias == "sell":
                flags["trend_align"] = slope_ok
            else:
                flags["trend_counter"] = True
        vol_ok = False
        if "tick_count" in window.columns and not window["tick_count"].empty:
            med_tick = window["tick_count"].median()
            last_tick = float(window["tick_count"].iloc[-1])
            vol_ok = med_tick > 0 and last_tick >= med_tick * 1.2
        # Volume profile đơn giản: VAH/VAL/POC từ price*volume trên cửa sổ
        if "volume" in df.columns and not df["volume"].empty:
            tail_vp = df.tail(120)
            if not tail_vp.empty:
                prices = tail_vp["close"].astype(float)
                vols = tail_vp["volume"].astype(float).abs()
                vol_ok_vp = False
                if "tick_count" in tail_vp.columns and not tail_vp["tick_count"].empty:
                    med_tick_vp = tail_vp["tick_count"].median()
                    last_tick_vp = tail_vp["tick_count"].iloc[-1]
                    vol_ok_vp = med_tick_vp > 0 and last_tick_vp >= med_tick_vp * 1.2
                if vols.sum() > 0:
                    def w_percentile(pct: float) -> float:
                        order = np.argsort(prices)
                        p_sorted = prices.iloc[order].to_numpy()
                        v_sorted = vols.iloc[order].to_numpy()
                        cum = np.cumsum(v_sorted)
                        thresh = pct * cum[-1]
                        idx = np.searchsorted(cum, thresh)
                        idx = min(idx, len(p_sorted) - 1)
                        return float(p_sorted[idx])
                    val = w_percentile(0.3)
                    vah = w_percentile(0.7)
                    poc = w_percentile(0.5)
                    last_high = float(window["high"].iloc[-1])
                    last_low = float(window["low"].iloc[-1])
                    last_close = float(window["close"].iloc[-1])
                    # quét qua VAH/VAL rồi đóng trong value area => từ chối mạnh
                    if (last_high > vah and val <= last_close <= vah) or (last_low < val and val <= last_close <= vah):
                        flags["volume_reject"] = True
                    # breakout khỏi value area kèm vol
                    if last_close > vah and last_high > vah and (vol_ok or vol_ok_vp):
                        flags["bos_volume"] = True
                    if last_close < val and last_low < val and (vol_ok or vol_ok_vp):
                        flags["bos_volume"] = True
                    # POC shift (POC khác median window)
                    poc_med = float(df["close"].tail(400).median()) if len(df["close"]) >= 400 else poc
                    if abs(poc - poc_med) / max(abs(poc_med), 1e-6) >= 0.002:
                        flags["confluence"] = True
        # volume/tick spike và lùi lại
        if "tick_count" in window.columns and not window["tick_count"].empty:
            med_tick = window["tick_count"].median()
            last_tick = float(window["tick_count"].iloc[-1])
            if med_tick > 0 and last_tick > med_tick * 1.5:
                flags["volume_spike"] = True
        # failed break: 2 close ngoài vùng
        closes_out = (window.tail(2)["close"] < z.lower - tol) | (window.tail(2)["close"] > z.upper + tol)
        if closes_out.all():
            flags["failed_break"] = True
        # retest mép vùng thất bại: 2 nến gần nhất đóng cửa sát mép nhưng không vượt
        last2 = window.tail(2)
        if not last2.empty:
            close = float(last2["close"].iloc[-1])
            prev_close = float(last2["close"].iloc[-2]) if len(last2) > 1 else close
            near_edge = (
                (abs(close - z.upper) <= tol and abs(prev_close - z.upper) <= tol)
                or (abs(close - z.lower) <= tol and abs(prev_close - z.lower) <= tol)
            )
            if near_edge:
                if closes_out.all():
                    flags["retest_fail"] = True
                else:
                    flags["retest_success"] = True
        # BOS + volume
        if len(window) >= 5 and "high" in window.columns and "low" in window.columns:
            local_high = float(window["high"].tail(3).max())
            local_low = float(window["low"].tail(3).min())
            prev_high = float(window["high"].head(len(window) - 1).max())
            prev_low = float(window["low"].head(len(window) - 1).min())
            if local_high > prev_high and vol_ok:
                flags["bos_volume"] = True
            if local_low < prev_low and vol_ok:
                flags["bos_volume"] = True
            if "atr" in window.columns and not window["atr"].empty:
                atr_recent = float(window["atr"].iloc[-1]) if not window["atr"].empty else 0.0
                rng_last = float(window["high"].iloc[-1] - window["low"].iloc[-1])
                if atr_recent > 0 and rng_last >= atr_recent * 1.5:
                    flags["displacement"] = True
        # time in zone: >=4 bar trong vùng trong 10 bar gần nhất
        if len(window) >= 4:
            inside = ((window["close"] >= z.lower) & (window["close"] <= z.upper)).tail(10)
            if inside.sum() >= 4:
                flags["time_in_zone"] = True
        # confluence: Fib/Orderblock
        if z.kind in ("fib", "orderblock"):
            flags["confluence"] = True
        # reversal/engulfing gần nhất nằm trong vùng
        if last_reversals:
            for rev in last_reversals:
                try:
                    rev_time = pd.to_datetime(rev.time)
                except Exception:
                    continue
                if hasattr(window, "index") and not window.empty:
                    # nếu reversal nằm trong 5 bar gần nhất
                    if rev_time >= pd.to_datetime(window["datetime"].iloc[-1]) - pd.to_timedelta("2h"):
                        flags["reversal_signal"] = True
                        break
        # Tín hiệu phân kỳ RSI/MACD ủng hộ hướng vùng (VD: phân kỳ đỉnh cho vùng sell)
        if divergences and target.bias in ("buy", "sell"):
            for d in divergences:
                if d.direction == target.bias:
                    flags["divergence_signal"] = True
                    break
        # nếu đã đủ nhiều cờ, dừng sớm
        if all(flags.values()):
            break
    # Tính điểm phản ứng: trọng số theo mức độ quan trọng, dồn về bias của vùng
    weights = {
        "wick_touch": 1.4,
        "sweep_reject": 1.6,
        "structure_flip": 1.2,
        "range_contraction": 0.8,
        "compression": 1.0,
        "volume_spike": 1.0,
        "volume_fade": 0.6,
        "structure_break": 1.0,
        "trend_align": 1.2,
        "volume_reject": 1.2,
        "reversal_signal": 1.4,
        "retest_success": 1.0,
        "retest_fail": 1.0,
        "bos_volume": 1.2,
        "time_in_zone": 0.6,
        "confluence": 1.0,
        "failed_break": 0.8,
        "trend_counter": 0.8,
        "strong_close": 1.2,
        "displacement": 1.0,
        "divergence_signal": 1.5,
        "session_active": 0.5,
    }
    score_total = sum(weights.get(k, 1.0) for k, v in flags.items() if v)
    bias = target.bias
    score_buy = score_total if bias == "buy" else (score_total if bias == "neutral" else 0.0)
    score_sell = score_total if bias == "sell" else (score_total if bias == "neutral" else 0.0)
    # Điểm sẵn sàng vào lệnh: chỉ cộng các tiêu chí tích cực, trừ điểm nếu có tín hiệu xấu
    positive_keys = {
        "wick_touch",
        "sweep_reject",
        "structure_flip",
        "range_contraction",
        "compression",
        "volume_spike",
        "reversal_signal",
        "retest_success",
        "bos_volume",
        "time_in_zone",
        "confluence",
        "structure_break",
        "volume_fade",
        "trend_align",
        "volume_reject",
        "strong_close",
        "displacement",
        "divergence_signal",
    }
    penalty_keys = {"failed_break", "retest_fail", "trend_counter"}
    total_positive = sum(weights[k] for k in positive_keys)
    pos_score = sum(weights[k] for k in positive_keys if flags.get(k))
    penalty = sum(weights[k] for k in penalty_keys if flags.get(k))
    readiness_raw = max(pos_score - penalty, 0.0)
    readiness_pct = round((readiness_raw / total_positive) * 100, 1) if total_positive > 0 else None
    strong_keys = {"sweep_reject", "wick_touch", "reversal_signal", "retest_success", "bos_volume", "strong_close", "displacement", "divergence_signal"}
    strong_count = sum(1 for k in strong_keys if flags.get(k))
    score_min = 2.5
    strong_needed = 3 if bias == "neutral" else 2
    entry_ready = (
        price_in_zone
        and readiness_pct is not None
        and readiness_pct >= 70.0
        and strong_count >= strong_needed
        and score_total >= score_min
        and session_active
    )  # cần giá trong vùng + tối thiểu 2 tín hiệu mạnh
    info = ReactionInfo(
        lower=float(target.lower),
        upper=float(target.upper),
        label=target.label or target.kind,
        bias=target.bias,
        timeframe=timeframe,
        score_total=round(score_total, 2) if score_total else None,
        score_buy=round(score_buy, 2) if score_buy else None,
        score_sell=round(score_sell, 2) if score_sell else None,
        readiness_pct=readiness_pct,
        entry_ready=entry_ready,
    )
    return flags, info


def _zones_for_tf(df_tf: pd.DataFrame, settings: Settings, tf: str) -> Tuple[List[Zone], List[FibLevel], List[str], List[DivergenceSignal]]:
    swings_tf = _compute_swings(df_tf, settings)
    fib_tf, swing_range_tf = _fib_levels(df_tf, swings_tf, settings)
    zones_tf: List[Zone] = []
    zones_tf.extend(_zones_from_swings(df_tf, swings_tf, settings, timeframe=tf))
    zones_tf.extend(_accumulation_zones(df_tf, settings, timeframe=tf))
    zones_tf.extend(_sweep_zones(swings_tf, df_tf, settings, timeframe=tf))
    zones_tf.extend(_impulse_zones(df_tf, timeframe=tf))
    touch_tol = getattr(settings, "touch_tolerance_ratio", DEFAULT_TOUCH_TOLERANCE_RATIO)
    fib_zones = [
        Zone(
            lower=f.price * (1 - touch_tol),
            upper=f.price * (1 + touch_tol),
            kind="fib",
            bias="buy" if swing_range_tf and swing_range_tf[2] == "up" else "sell" if swing_range_tf else "neutral",
            trend="neutral",
            timeframe=tf,
            label=f"Mức Fibonacci {f.label}",
            reason=f.reason or _fib_reason(f.kind, f.price, swing_range_tf[2] if swing_range_tf else "neutral"),
            strength=1.0,
        )
        for f in fib_tf
    ]
    zones_tf.extend(fib_zones)
    zones_tf = _merge_zones(zones_tf, tolerance_ratio=touch_tol * 2)
    div_signals_tf, divergence_tf = _detect_divergences(df_tf, swings_tf, fib_tf, settings, timeframe=tf)
    return zones_tf, fib_tf, divergence_tf, div_signals_tf


def _merge_zones(zones: List[Zone], *, tolerance_ratio: float = 0.0015) -> List[Zone]:
    if not zones:
        return []
    zones_sorted = sorted(zones, key=lambda z: (z.kind, z.bias, z.lower))
    merged: List[Zone] = []
    for zone in zones_sorted:
        if (
            merged
            and zone.kind == merged[-1].kind
            and zone.bias == merged[-1].bias
            and zone.lower <= merged[-1].upper * (1 + tolerance_ratio)
            and (max(merged[-1].upper, zone.upper) - min(merged[-1].lower, zone.lower))
            <= max(zone.upper - zone.lower, merged[-1].upper - merged[-1].lower, 1e-9) * 2.0
        ):
            merged[-1].upper = max(merged[-1].upper, zone.upper)
            merged[-1].lower = min(merged[-1].lower, zone.lower)
            if zone.reason and zone.reason not in (merged[-1].reason or ""):
                merged[-1].reason = f"{merged[-1].reason}; {zone.reason}"
            merged[-1].strength = max(merged[-1].strength, zone.strength)
            merged[-1].label = merged[-1].label or zone.label
        else:
            merged.append(zone)
    return sorted(merged, key=lambda z: z.lower)


def _detect_divergences(
    df: pd.DataFrame,
    swings: List[Tuple[int, float, str]],
    fibs: List[FibLevel],
    settings: Settings,
    timeframe: str,
) -> Tuple[List[DivergenceSignal], List[str]]:
    """Phát hiện phân kỳ thường & phân kỳ ẩn trên RSI và MACD Histogram."""
    if df.empty or not swings:
        return [], []

    osc_rsi = df["rsi"] if "rsi" in df.columns else rsi(df["close"])
    osc_macd = df["macd_hist"] if "macd_hist" in df.columns else None
    if osc_macd is None and "close" in df.columns:
        try:
            _, _, osc_macd = macd(df["close"])
        except Exception:
            osc_macd = None

    highs = [s for s in swings if s[2] == "high"]
    lows = [s for s in swings if s[2] == "low"]

    signals: List[DivergenceSignal] = []
    notes: List[str] = []

    def _get_val(series: Optional[pd.Series], idx: int | object) -> Optional[float]:
        if series is None or series.empty:
            return None
        try:
            if idx in series.index:
                val = series.loc[idx]
                return float(val.iloc[0]) if hasattr(val, "iloc") else float(val)
        except Exception:
            pass
        try:
            if isinstance(idx, int) and 0 <= idx < len(series):
                return float(series.iloc[idx])
        except Exception:
            pass
        return None

    def _get_time(idx: int | object) -> datetime:
        if "datetime" in df.columns:
            dt_col = df["datetime"]
            try:
                if idx in dt_col.index:
                    val = dt_col.loc[idx]
                    ts = val.iloc[0] if hasattr(val, "iloc") else val
                    return pd.to_datetime(ts).to_pydatetime()
            except Exception:
                pass
            try:
                if isinstance(idx, int) and 0 <= idx < len(dt_col):
                    return pd.to_datetime(dt_col.iloc[idx]).to_pydatetime()
            except Exception:
                pass
        return datetime.now(timezone.utc)

    # Kiểm tra phân kỳ đỉnh (Regular & Hidden Bearish)
    if len(highs) >= 2:
        max_pairs = min(3, len(highs) - 1)
        for offset in range(1, max_pairs + 1):
            h1 = highs[-(offset + 1)]
            h2 = highs[-offset]
            p1, p2 = float(h1[1]), float(h2[1])
            if abs(p2 - p1) / max(p1, 1e-6) < 0.0002:
                continue

            r1, r2 = _get_val(osc_rsi, h1[0]), _get_val(osc_rsi, h2[0])
            m1, m2 = _get_val(osc_macd, h1[0]), _get_val(osc_macd, h2[0])

            # 1. Phân kỳ thường giảm (Regular Bearish): Giá đỉnh cao hơn, chỉ báo đỉnh thấp hơn
            if p2 > p1:
                rsi_div = r1 is not None and r2 is not None and (r1 - r2) >= 0.5
                macd_div = m1 is not None and m2 is not None and (m1 - m2) >= 0.01
                if rsi_div or macd_div:
                    ind = "both" if (rsi_div and macd_div) else ("rsi" if rsi_div else "macd")
                    ind_lbl = "RSI & MACD" if ind == "both" else ind.upper()
                    fib_hit = _nearest_fib(p2, fibs)
                    extra = f" gần Fib {fib_hit}" if fib_hit else ""
                    sig_time = _get_time(h2[0])
                    signals.append(
                        DivergenceSignal(
                            time=sig_time,
                            type="regular_bearish",
                            indicator=ind,
                            price=p2,
                            osc_value=round(r2 if r2 is not None else (m2 or 0.0), 1),
                            description=f"Phân kỳ thường giảm [{ind_lbl}] tại đỉnh {p2:.2f}{extra} ➔ KẾT LUẬN: ĐẢO CHIỀU GIẢM (Canh BÁN)",
                            direction="sell",
                            timeframe=timeframe,
                        )
                    )
                    notes.append(
                        f"🔻 Phân kỳ đỉnh [{ind_lbl}] quanh {p2:.2f}{extra} ➔ KẾT LUẬN: ĐẢO CHIỀU GIẢM (lực mua suy kiệt). Hành động: Chốt lời lệnh MUA, canh BÁN khi nến đảo chiều."
                    )
                    break

            # 2. Phân kỳ ẩn giảm (Hidden Bearish): Giá đỉnh thấp hơn, chỉ báo đỉnh cao hơn
            elif p2 < p1:
                rsi_div = r1 is not None and r2 is not None and (r2 - r1) >= 0.5
                macd_div = m1 is not None and m2 is not None and (m2 - m1) >= 0.01
                if rsi_div or macd_div:
                    ind = "both" if (rsi_div and macd_div) else ("rsi" if rsi_div else "macd")
                    ind_lbl = "RSI & MACD" if ind == "both" else ind.upper()
                    sig_time = _get_time(h2[0])
                    signals.append(
                        DivergenceSignal(
                            time=sig_time,
                            type="hidden_bearish",
                            indicator=ind,
                            price=p2,
                            osc_value=round(r2 if r2 is not None else (m2 or 0.0), 1),
                            description=f"Phân kỳ ẩn giảm [{ind_lbl}] tại đỉnh {p2:.2f} ➔ KẾT LUẬN: TIẾP DIỄN GIẢM (BÁN theo trend)",
                            direction="sell",
                            timeframe=timeframe,
                        )
                    )
                    notes.append(
                        f"🔻 Phân kỳ ẩn giảm [{ind_lbl}] quanh {p2:.2f} ➔ KẾT LUẬN: TIẾP DIỄN XU HƯỚNG GIẢM. Hành động: Tuyệt đối không bắt đáy, ưu tiên BÁN theo xu hướng khi giá hồi."
                    )
                    break

    # Kiểm tra phân kỳ đáy (Regular & Hidden Bullish)
    if len(lows) >= 2:
        max_pairs = min(3, len(lows) - 1)
        for offset in range(1, max_pairs + 1):
            l1 = lows[-(offset + 1)]
            l2 = lows[-offset]
            p1, p2 = float(l1[1]), float(l2[1])
            if abs(p2 - p1) / max(p1, 1e-6) < 0.0002:
                continue

            r1, r2 = _get_val(osc_rsi, l1[0]), _get_val(osc_rsi, l2[0])
            m1, m2 = _get_val(osc_macd, l1[0]), _get_val(osc_macd, l2[0])

            # 3. Phân kỳ thường tăng (Regular Bullish): Giá đáy thấp hơn, chỉ báo đáy cao hơn
            if p2 < p1:
                rsi_div = r1 is not None and r2 is not None and (r2 - r1) >= 0.5
                macd_div = m1 is not None and m2 is not None and (m2 - m1) >= 0.01
                if rsi_div or macd_div:
                    ind = "both" if (rsi_div and macd_div) else ("rsi" if rsi_div else "macd")
                    ind_lbl = "RSI & MACD" if ind == "both" else ind.upper()
                    fib_hit = _nearest_fib(p2, fibs)
                    extra = f" gần Fib {fib_hit}" if fib_hit else ""
                    sig_time = _get_time(l2[0])
                    signals.append(
                        DivergenceSignal(
                            time=sig_time,
                            type="regular_bullish",
                            indicator=ind,
                            price=p2,
                            osc_value=round(r2 if r2 is not None else (m2 or 0.0), 1),
                            description=f"Phân kỳ thường tăng [{ind_lbl}] tại đáy {p2:.2f}{extra} ➔ KẾT LUẬN: ĐẢO CHIỀU TĂNG (Canh MUA)",
                            direction="buy",
                            timeframe=timeframe,
                        )
                    )
                    notes.append(
                        f"🟢 Phân kỳ đáy [{ind_lbl}] quanh {p2:.2f}{extra} ➔ KẾT LUẬN: ĐẢO CHIỀU TĂNG (lực bán suy kiệt). Hành động: Chốt lời lệnh BÁN, canh MUA khi nến đảo chiều."
                    )
                    break

            # 4. Phân kỳ ẩn tăng (Hidden Bullish): Giá đáy cao hơn, chỉ báo đáy thấp hơn
            elif p2 > p1:
                rsi_div = r1 is not None and r2 is not None and (r1 - r2) >= 0.5
                macd_div = m1 is not None and m2 is not None and (m1 - m2) >= 0.01
                if rsi_div or macd_div:
                    ind = "both" if (rsi_div and macd_div) else ("rsi" if rsi_div else "macd")
                    ind_lbl = "RSI & MACD" if ind == "both" else ind.upper()
                    sig_time = _get_time(l2[0])
                    signals.append(
                        DivergenceSignal(
                            time=sig_time,
                            type="hidden_bullish",
                            indicator=ind,
                            price=p2,
                            osc_value=round(r2 if r2 is not None else (m2 or 0.0), 1),
                            description=f"Phân kỳ ẩn tăng [{ind_lbl}] tại đáy {p2:.2f} ➔ KẾT LUẬN: TIẾP DIỄN TĂNG (MUA theo trend)",
                            direction="buy",
                            timeframe=timeframe,
                        )
                    )
                    notes.append(
                        f"🟢 Phân kỳ ẩn tăng [{ind_lbl}] quanh {p2:.2f} ➔ KẾT LUẬN: TIẾP DIỄN XU HƯỚNG TĂNG. Hành động: Canh MUA khi giá pullback, giữ vị thế tăng."
                    )
                    break

    return signals, notes


def _divergence_notes(df: pd.DataFrame, swings: List[Tuple[int, float, str]], fibs: List[FibLevel], settings: Settings) -> List[str]:
    _, notes = _detect_divergences(df, swings, fibs, settings, timeframe="current")
    return notes


def _nearest_fib(price: float, fibs: List[FibLevel], tolerance: float = 0.002) -> Optional[str]:
    if not fibs:
        return None
    closest = min(fibs, key=lambda f: abs(f.price - price) / price)
    if abs(closest.price - price) / price <= tolerance:
        return closest.label
    return None


def _detect_sweep(df: pd.DataFrame, swings: List[Tuple[int, float, str]], settings: Settings) -> Optional[SweepNote]:
    if df.empty or len(swings) < 2:
        return None
    last_close = df["close"].iloc[-1]
    zz_depth = getattr(settings, "zigzag_depth", DEFAULT_ZIGZAG_DEPTH)
    recent_high = df["high"].tail(zz_depth).max()
    recent_low = df["low"].tail(zz_depth).min()
    last_high = max((s for s in swings if s[2] == "high"), key=lambda x: x[0], default=None)
    last_low = max((s for s in swings if s[2] == "low"), key=lambda x: x[0], default=None)
    if last_high and recent_high > last_high[1] and last_close < last_high[1]:
        return SweepNote(direction="sell", note="Vừa quét đỉnh gần nhất rồi đóng dưới – cân nhắc bán nhanh")
    if last_low and recent_low < last_low[1] and last_close > last_low[1]:
        return SweepNote(direction="buy", note="Vừa quét đáy gần nhất rồi bật lên – cân nhắc mua nhanh")
    return None


def _zones_from_swings(df: pd.DataFrame, swings: List[Tuple[int, float, str]], settings: Settings, timeframe: str) -> List[Zone]:
    zones: List[Zone] = []
    for idx, price, side in swings[-40:]:
        atr_val = float(df["atr"].iloc[idx]) if "atr" in df.columns else 0.0
        zones.append(_swing_zone(price, side, atr_val, settings, timeframe=timeframe))
    return zones


def _pivot_zones(swings: List[Tuple[int, float, str]], settings: Settings, timeframe: str) -> List[Zone]:
    zones: List[Zone] = []
    touch_tol = getattr(settings, "touch_tolerance_ratio", DEFAULT_TOUCH_TOLERANCE_RATIO)
    for idx, price, side in swings[-30:]:
        buffer = price * touch_tol
        bias = "sell" if side == "high" else "buy"
        zones.append(
            Zone(
                lower=price - buffer,
                upper=price + buffer,
                kind="pivot",
                bias=bias,
                trend="neutral",
                timeframe=timeframe,
                label="Điểm xoay đỉnh" if side == "high" else "Điểm xoay đáy",
                reason="Điểm xoay N phiên gần nhất",
                strength=0.9,
            )
        )
    return zones


def _convert_candles(df: pd.DataFrame, limit: Optional[int] = None) -> List[Candle]:
    if df.empty:
        return []
    tail = df.tail(limit) if limit is not None else df
    return [
        Candle(
            datetime=row["datetime"].to_pydatetime() if hasattr(row["datetime"], "to_pydatetime") else row["datetime"],
            open=float(row["open"]),
            high=float(row["high"]),
            low=float(row["low"]),
            close=float(row["close"]),
            volume=(0.0 if pd.isna(row.get("volume")) else float(row.get("volume") or 0.0)) if "volume" in row else None,
            tick_count=(0 if pd.isna(row.get("tick_count")) else int(row.get("tick_count") or 0)) if "tick_count" in row else None,
        )
        for _, row in tail.iterrows()
    ]


def _detect_market_regime(df: pd.DataFrame, zones: List[Zone], settings: Settings) -> str:
    """Xác định trạng thái thị trường: Tích luỹ, Phân phối hay Sóng đẩy."""
    if df.empty or "close" not in df.columns:
        return "Chưa rõ"
    last_price = float(df["close"].iloc[-1])
    atr_val = float(df["atr"].iloc[-1]) if ("atr" in df.columns and pd.notna(df["atr"].iloc[-1])) else 0.0

    # 1. Kiểm tra nến xung lực gần nhất (1-2 nến gần nhất có thân lớn)
    if atr_val > 0 and len(df) >= 2:
        last_row = df.iloc[-1]
        body = float(last_row["close"] - last_row["open"])
        if abs(body) >= 1.7 * atr_val:
            return "⚡ Sóng đẩy tăng" if body > 0 else "⚡ Sóng đẩy giảm"

    # 2. Kiểm tra nếu giá đang nằm trực tiếp trong vùng tích luỹ hoặc phân phối
    for z in zones:
        if z.lower <= last_price <= z.upper:
            if z.kind == "accumulation":
                return "📦 Range Tích luỹ"
            if z.kind == "distribution":
                return "⚠️ Vùng Phân phối"

    # 3. Kiểm tra vùng tích luỹ/phân phối gần nhất
    accum_dist_zones = [z for z in zones if z.kind in ("accumulation", "distribution")]
    if accum_dist_zones:
        nearest = min(accum_dist_zones, key=lambda z: min(abs(last_price - z.lower), abs(last_price - z.upper)))
        dist = min(abs(last_price - nearest.lower), abs(last_price - nearest.upper))
        if atr_val > 0 and dist <= 1.2 * atr_val:
            return "📦 Range Tích luỹ" if nearest.kind == "accumulation" else "⚠️ Vùng Phân phối"

    # 4. Kiểm tra xung lực theo chuỗi nến gần nhất (Displacement)
    if len(df) >= 4 and atr_val > 0:
        net_move = float(df["close"].iloc[-1] - df["close"].iloc[-4])
        if abs(net_move) >= 2.2 * atr_val:
            return "⚡ Sóng đẩy tăng" if net_move > 0 else "⚡ Sóng đẩy giảm"

    # 5. Mặc định theo ATR percentile
    atr_threshold = rolling_percentile(df["atr"].dropna(), getattr(settings, "atr_percentile", DEFAULT_ATR_PERCENTILE)) if "atr" in df.columns else 0
    if atr_val > 0 and atr_val <= atr_threshold:
        return "📦 Tích luỹ (Biên hẹp)"

    return "🔄 Đi ngang / Dao động"


def build_snapshot(
    df_ticks: pd.DataFrame,
    settings: Settings,
    *,
    symbol: Optional[str] = None,
    frames_override: Optional[Dict[str, pd.DataFrame]] = None,
) -> AnalysisSnapshot:
    frames = _enrich_frames(frames_override, settings) if frames_override else _prepare_timeframes(df_ticks, settings)
    tf_main = "9min" if "9min" in frames else next(iter(frames.keys()))
    df_main = frames.get(tf_main, pd.DataFrame())

    zones_by_tf: Dict[str, List[Zone]] = {}
    fib_by_tf: Dict[str, List[FibLevel]] = {}
    ann_by_tf: Dict[str, List[str]] = {}
    divergences_by_tf: Dict[str, List[DivergenceSignal]] = {}
    strong_by_tf: Dict[str, List[StrongLevel]] = {}
    order_blocks_all: List[Zone] = []
    last_rev_by_tf: Dict[str, List[ReversalSignal]] = {}
    breakouts_by_tf: Dict[str, List[BreakoutSignal]] = {}

    for tf, frame in frames.items():
        zones_tf, fib_tf, div_tf, div_sigs_tf = _zones_for_tf(frame, settings, tf)
        zones_by_tf[tf] = zones_tf
        fib_by_tf[tf] = fib_tf
        ann_by_tf[tf] = div_tf
        divergences_by_tf[tf] = div_sigs_tf
        last_price_tf = float(frame["close"].iloc[-1]) if not frame.empty else None
        ref_time_tf = pd.to_datetime(frame["datetime"].iloc[-1]) if (not frame.empty and "datetime" in frame.columns) else None
        strong_by_tf[tf] = _nearest_strong_levels(zones_tf, last_price_tf, ref_time_tf)
        last_rev_by_tf[tf] = _detect_last_reversals(frame, tf)
        # Order block dựa trên breakout khung này
        br_tf = _detect_breakouts(frame, zones_tf, tf)
        breakouts_by_tf[tf] = br_tf
        ob_tf = _detect_order_blocks(frame, br_tf, settings, timeframe=tf)
        order_blocks_all.extend(ob_tf)
        zones_by_tf[tf].extend(ob_tf)

    zones = zones_by_tf.get(tf_main, [])
    fib_levels = fib_by_tf.get(tf_main, [])

    trend_h4_raw = _detect_trend(frames.get("4h", pd.DataFrame()), settings)
    trend_h1_raw = _detect_trend(frames.get("1h", pd.DataFrame()), settings)
    bias_raw = trend_h1_raw if trend_h1_raw != "neutral" else trend_h4_raw

    sweep_note = _detect_sweep(df_main, _compute_swings(df_main, settings), settings)
    divergence = ann_by_tf.get(tf_main, [])
    divergences = divergences_by_tf.get(tf_main, [])
    last_reversals = _detect_last_reversals(df_main, tf_main)
    breakouts = breakouts_by_tf.get(tf_main, [])
    zones = _merge_zones(zones)
    annotations = _render_annotations(
        zones,
        bias_raw,
        trend_h4_raw,
        trend_h1_raw,
        df_main,
        sweep_note,
        divergence,
        last_reversals,
        breakouts,
    )

    trend_h4 = _to_vi_trend(trend_h4_raw)
    trend_h1 = _to_vi_trend(trend_h1_raw)
    bias = _to_vi_bias(bias_raw)

    candles_payload: Dict[str, List[Candle]] = {}
    for tf, frame in frames.items():
        frame_for_payload = frame.tail(PAYLOAD_CANDLE_LIMIT)
        candles_payload[tf] = _convert_candles(frame_for_payload, limit=PAYLOAD_CANDLE_LIMIT)

    last_price = float(df_main["close"].iloc[-1]) if not df_main.empty else None
    ref_time = pd.to_datetime(df_main["datetime"].iloc[-1]) if (not df_main.empty and "datetime" in df_main.columns) else None
    weekly_fibs = _weekly_fib_levels(frames, settings, last_price=last_price)
    reaction_flags, reaction_zone = _reaction_flags(
        df_main,
        zones,
        settings,
        timeframe=tf_main,
        last_reversals=last_reversals,
        divergences=divergences,
    )
    target_sym = symbol or settings.symbol
    lmap = liquidity_context.load_liquidity_map()
    sym_map_entry = liquidity_context._find_symbol_entry(lmap, target_sym)
    raw_kls = [
        kl for kl in (sym_map_entry.get("key_levels") or [])
        if isinstance(kl, dict) and kl.get("enabled", True) is not False and "price" in kl
    ]
    plan_keys = [
        PlanKey(
            level=float(kl["price"]),
            note=str(kl.get("label") or kl.get("kind", "key")),
            kind=str(kl.get("side") or "neutral"),
        )
        for kl in raw_kls
    ]
    plan_alerts_all = [f"{pk.kind.upper() if pk.kind else 'KEY'} @ {pk.level:g}: {pk.note}" for pk in plan_keys[:12]]
    tol_px = 120.0 if "BTC" in target_sym.upper() else (2.5 if "XAU" in target_sym.upper() else (0.08 if "JPY" in target_sym.upper() else 0.0008))
    plan_alerts = (
        [
            f"Chạm mốc Plan {pk.level:g} ({pk.note})"
            for pk in plan_keys
            if abs(float(last_price) - pk.level) <= tol_px
        ]
        if last_price is not None
        else []
    )

    rsi_by_tf: Dict[str, float] = {}
    market_regime_by_tf: Dict[str, str] = {}
    for tf, frame in frames.items():
        if not frame.empty and "rsi" in frame.columns and pd.notna(frame["rsi"].iloc[-1]):
            rsi_by_tf[tf] = round(float(frame["rsi"].iloc[-1]), 1)
        zones_tf_curr = zones_by_tf.get(tf, [])
        market_regime_by_tf[tf] = _detect_market_regime(frame, zones_tf_curr, settings)

    rsi_current = rsi_by_tf.get(tf_main)
    market_regime = market_regime_by_tf.get(tf_main, "🔄 Đi ngang / Dao động")

    return AnalysisSnapshot(
        symbol=symbol or settings.symbol,
        bias=bias or "trung lập",
        trend_h4=trend_h4,
        trend_h1=trend_h1,
        last_price=last_price,
        timeframes=candles_payload,
        zones=zones,
        order_blocks=order_blocks_all,
        fib_levels=fib_levels,
        fib_levels_by_tf=fib_by_tf,
        weekly_fib_levels=weekly_fibs,
        zones_by_tf=zones_by_tf,
        strong_levels_by_tf=strong_by_tf,
        annotations=annotations,
        annotations_by_tf=ann_by_tf,
        last_reversals_by_tf=last_rev_by_tf,
        sweep_note=sweep_note,
        last_reversals=last_reversals,
        breakouts=breakouts,
        strong_levels=_nearest_strong_levels(zones, last_price, ref_time),
        reaction_zone=reaction_zone,
        reaction_flags=reaction_flags,
        plan_alerts=plan_alerts,
        plan_alerts_all=plan_alerts_all,
        plan_keys=plan_keys,
        breakouts_by_tf=breakouts_by_tf,
        rsi_current=rsi_current,
        rsi_by_tf=rsi_by_tf,
        market_regime=market_regime,
        market_regime_by_tf=market_regime_by_tf,
        divergences=divergences,
        divergences_by_tf=divergences_by_tf,
    )


def _render_annotations(
    zones: List[Zone],
    bias: str,
    trend_h4: str,
    trend_h1: str,
    df_main: pd.DataFrame,
    sweep_note: Optional[SweepNote],
    divergence_notes: List[str],
    last_reversals: List[ReversalSignal],
    breakouts: List[BreakoutSignal],
) -> List[str]:
    lines: List[str] = []
    sorted_zones = sorted(zones, key=lambda z: z.lower)
    for z in sorted_zones:
        if z.bias == "buy" and bias == "bull":
            action = "Ưu tiên mua khi giá hồi chạm vùng"
        elif z.bias == "sell" and bias == "bear":
            action = "Ưu tiên bán khi giá hồi chạm vùng"
        elif z.bias == "buy":
            action = "Quan sát phản ứng, cân nhắc mua khi có nến đảo chiều"
        elif z.bias == "sell":
            action = "Quan sát phản ứng, cân nhắc bán khi có nến đảo chiều"
        else:
            action = "Quan sát phản ứng giá"

        label = z.label or z.kind
        lines.append(
            f"- {z.lower:.2f}–{z.upper:.2f}: {label} (ưu tiên: {_to_vi_bias_text(z.bias)} | H4={_to_vi_trend(trend_h4)}, H1={_to_vi_trend(trend_h1)})"
        )
        lines.append(f"    • Hành động: {action}")
    if sweep_note:
        lines.append(f"- {sweep_note.note}")
    for rev in last_reversals[:2]:
        lines.append(f"- {rev.note}")
    for bo in breakouts:
        lines.append(f"- {bo.note}")
    lines.extend(divergence_notes)
    if df_main.empty:
        lines.append("- Thiếu dữ liệu chính để dựng vùng.")
    return lines


def _to_vi_trend(trend: str) -> str:
    mapping = {"bull": "tăng", "bear": "giảm", "neutral": "trung lập"}
    return mapping.get(trend, trend)


def _to_vi_bias(bias: str) -> str:
    mapping = {"bull": "tăng", "bear": "giảm", "neutral": "trung lập"}
    return mapping.get(bias, bias)


def _to_vi_bias_text(bias: str) -> str:
    mapping = {"buy": "mua", "sell": "bán", "neutral": "trung lập", "bull": "tăng", "bear": "giảm"}
    return mapping.get(bias, bias)


def _impulse_zones(df: pd.DataFrame, timeframe: str, lookback: int = 150, atr_mult: float = 2.2) -> List[Zone]:
    """Vùng tăng/giảm mạnh: thân nến lớn hơn ngưỡng ATR."""
    if df.empty or "atr" not in df.columns:
        return []
    tail = df.tail(lookback)
    zones: List[Zone] = []
    for _, row in tail.iterrows():
        atr_val = float(row.get("atr") or 0.0)
        if atr_val <= 0:
            continue
        body = float(row["close"] - row["open"])
        if abs(body) < atr_val * atr_mult:
            continue
        lower = float(min(row["open"], row["close"]))
        upper = float(max(row["open"], row["close"]))
        if body > 0:
            zones.append(
                Zone(
                    lower=lower,
                    upper=upper,
                    kind="impulse",
                    bias="buy",
                    trend="bull",
                    timeframe=timeframe,
                    label="Vùng tăng mạnh",
                    reason=f"Thân nến tăng > {atr_mult:.1f} ATR",
                    strength=1.0,
                )
            )
        else:
            zones.append(
                Zone(
                    lower=lower,
                    upper=upper,
                    kind="impulse",
                    bias="sell",
                    trend="bear",
                    timeframe=timeframe,
                    label="Vùng giảm mạnh",
                    reason=f"Thân nến giảm > {atr_mult:.1f} ATR",
                    strength=1.0,
                )
            )
    return zones


def _fib_reason(kind: str, price: float, direction: str) -> str:
    price_txt = f"{price:.2f}"
    if kind == "Hồi quy":
        if direction == "up":
            return f"Hồi quy: nếu đang GIỮ lệnh MUA, có thể bổ sung khi hồi về {price_txt}; nếu chưa có vị thế, chờ tín hiệu mua quanh {price_txt}."
        if direction == "down":
            return f"Hồi quy: nếu đang GIỮ lệnh BÁN, có thể bổ sung khi hồi lên {price_txt}; nếu chưa có vị thế, chờ tín hiệu bán quanh {price_txt}."
        return f"Hồi quy: vùng chờ pullback quanh {price_txt}."
    # Mở rộng
    if direction == "up":
        return f"Mở rộng: nếu đang MUA, chốt lời một phần quanh {price_txt}; nếu chưa có vị thế, tránh đuổi, chờ hồi."
    if direction == "down":
        return f"Mở rộng: nếu đang BÁN, chốt lời một phần quanh {price_txt}; nếu chưa có vị thế, tránh đuổi, chờ hồi."
    return f"Mở rộng: vùng mục tiêu/chốt lời quanh {price_txt}."


def _detect_last_reversals(df: pd.DataFrame, timeframe: str, lookback: int = 120, max_count: int = 2) -> List[ReversalSignal]:
    """Phát hiện tối đa max_count nến đảo chiều gần nhất (engulfing / hammer / shooting star)."""
    results: List[ReversalSignal] = []
    if df.empty or len(df) < 2:
        return results
    window = df.tail(lookback).reset_index(drop=True)
    # Bỏ nến đang chạy để chỉ xét nến đã đóng
    if len(window) <= 1:
        return results
    window = window.iloc[:-1]
    if len(window) < 1:
        return results
    for i in range(len(window) - 1, 0, -1):
        cur = window.iloc[i]
        prev = window.iloc[i - 1]
        o, h, l, c = float(cur["open"]), float(cur["high"]), float(cur["low"]), float(cur["close"])
        o2, c2 = float(prev["open"]), float(prev["close"])
        body = abs(c - o)
        upper = h - max(o, c)
        lower = min(o, c) - l
        body_prev = abs(c2 - o2)

        def _ts(val: object) -> object:
            return val.to_pydatetime() if hasattr(val, "to_pydatetime") else val

        # Nhấn chìm tăng
        if c > o and c2 < o2 and c >= o2 and o <= c2 and body >= body_prev * 1.05:
            results.append(
                ReversalSignal(
                    timeframe=timeframe,
                    time=_ts(cur["datetime"]),
                    price=c,
                    direction="buy",
                    pattern="Nhấn chìm tăng",
                    note=f"Nến đảo chiều (nhấn chìm tăng) tại {c:.2f}",
                )
            )
        # Nhấn chìm giảm
        elif c < o and c2 > o2 and o >= c2 and c <= o2 and body >= body_prev * 1.05:
            results.append(
                ReversalSignal(
                    timeframe=timeframe,
                    time=_ts(cur["datetime"]),
                    price=c,
                    direction="sell",
                    pattern="Nhấn chìm giảm",
                    note=f"Nến đảo chiều (nhấn chìm giảm) tại {c:.2f}",
                )
            )
        # Hammer
        elif body > 0 and lower >= body * 2 and upper <= body:
            results.append(
                ReversalSignal(
                    timeframe=timeframe,
                    time=_ts(cur["datetime"]),
                    price=c,
                    direction="buy",
                    pattern="Búa",
                    note=f"Nến búa (khả năng bật lên) tại {c:.2f}",
                )
            )
        # Shooting star
        elif body > 0 and upper >= body * 2 and lower <= body:
            results.append(
                ReversalSignal(
                    timeframe=timeframe,
                    time=_ts(cur["datetime"]),
                    price=c,
                    direction="sell",
                    pattern="Sao băng",
                    note=f"Nến sao băng (khả năng đảo chiều giảm) tại {c:.2f}",
                )
            )
        if len(results) >= max_count:
            break
    return results


def _detect_breakouts(df: pd.DataFrame, zones: List[Zone], timeframe: str, atr_buffer_mult: float = 0.2, lookback: int = 200) -> List[BreakoutSignal]:
    """Phát hiện breakout (ưu tiên nến mới nhất, nếu không có thì trả về breakout gần nhất trong lookback)."""
    if df.empty or "close" not in df.columns or not zones:
        return []
    window = df.tail(lookback).reset_index(drop=True)
    results: List[BreakoutSignal] = []

    def _append_break(idx: int, zone: Zone, direction: str, price: float, atr_val: float) -> None:
        bound = zone.upper if direction == "up" else zone.lower
        note = (
            f"Break {'lên' if direction=='up' else 'xuống'}: đóng {'trên' if direction=='up' else 'dưới'} vùng {zone.label} "
            f"({bound:.2f}) tại {price:.2f}, ATR={atr_val:.2f}. "
            f"Nếu chưa có vị thế: cân nhắc chờ retest mép vùng để {'mua' if direction=='up' else 'bán'}. "
            f"Nếu đang {'BÁN' if direction=='up' else 'MUA'}: cân nhắc thoát/bớt."
        )
        t = window.loc[idx, "datetime"]
        results.append(
            BreakoutSignal(
                timeframe=timeframe,
                time=t.to_pydatetime() if hasattr(t, "to_pydatetime") else t,
                price=price,
                direction=direction,
                zone_bias=zone.bias,
                zone_label=zone.label or zone.kind,
                atr=atr_val,
                note=note,
            )
        )

    for i in range(len(window) - 1, 0, -1):
        cur = window.iloc[i]
        prev = window.iloc[i - 1]
        atr_val = float(cur["atr"]) if "atr" in window.columns and not pd.isna(cur.get("atr")) else 0.0
        buffer = atr_val * atr_buffer_mult
        close = float(cur["close"])
        prev_close = float(prev["close"]) if "close" in window.columns else close

        for z in zones:
            inside_prev = (prev_close >= z.lower - buffer) and (prev_close <= z.upper + buffer)
            if close > z.upper + buffer and (inside_prev or close - buffer <= z.upper * 1.01):
                _append_break(i, z, "up", close, atr_val)
                break
            if close < z.lower - buffer and (inside_prev or close + buffer >= z.lower * 0.99):
                _append_break(i, z, "down", close, atr_val)
                break
        if results:
            break  # chỉ lấy breakout gần nhất

    return results


def _detect_order_blocks(
    df: pd.DataFrame,
    breakouts: List[BreakoutSignal],
    settings: Settings,
    *,
    timeframe: str,
    lookback: int = 80,
    atr_mult: float = 0.15,
) -> List[Zone]:
    """Tìm Order Block dựa trên breakout gần nhất: nến ngược chiều cuối trước cú break."""
    if df.empty or not breakouts:
        return []
    bo = breakouts[0]
    ts = pd.to_datetime(bo.time)
    if "datetime" not in df.columns:
        return []
    df = df.copy()
    df["datetime"] = pd.to_datetime(df["datetime"])
    try:
        idx_near = (df["datetime"] - ts).abs().idxmin()
    except Exception:
        return []
    start_idx = max(0, idx_near - lookback)
    window = df.iloc[start_idx : idx_near + 1]
    if window.empty:
        return []

    if bo.direction == "up":
        ob_rows = window[(window["close"] < window["open"])].copy()
        bias = "buy"
        label = "Order Block mua"
        action = "Nếu chưa có vị thế: chờ giá hồi về vùng để tìm tín hiệu mua; nếu đang BÁN: cân nhắc thoát/bớt khi giá chạm vùng."
    else:
        ob_rows = window[(window["close"] > window["open"])].copy()
        bias = "sell"
        label = "Order Block bán"
        action = "Nếu chưa có vị thế: chờ giá hồi lên vùng để tìm tín hiệu bán; nếu đang MUA: cân nhắc thoát/bớt khi giá chạm vùng."

    if ob_rows.empty:
        return []
    candle = ob_rows.iloc[-1]
    atr_val = float(candle["atr"]) if "atr" in window.columns and not pd.isna(candle.get("atr")) else 0.0
    buffer = atr_val * atr_mult
    lower = float(candle["low"]) - buffer
    upper = float(candle["high"]) + buffer
    reason = f"{label} trước breakout {bo.zone_label}. {action}"
    return [
        Zone(
            lower=lower,
            upper=upper,
            kind="orderblock",
            bias=bias,
            trend="neutral",
            timeframe=timeframe,
            label=label,
            reason=reason,
            strength=1.05,
        )
    ]


def build_pools_for_frame(df: pd.DataFrame, zones: List[Zone], *, timeframe: str) -> Tuple[List[LiquidityPool], LiquidityState]:
    """Tóm tắt pool thanh khoản + trạng thái biến động cho một khung."""
    pools: List[LiquidityPool] = []
    if df is None:
        df = pd.DataFrame()
    has_atr_col = "atr" in df.columns
    has_enough_bars = not df.empty and len(df) >= 14 and "close" in df.columns
    last_price = (
        float(df["close"].iloc[-1])
        if (has_enough_bars if has_atr_col else (not df.empty and "close" in df.columns))
        else None
    )
    raw_atr = float(df["atr"].iloc[-1]) if has_enough_bars and has_atr_col and pd.notna(df["atr"].iloc[-1]) else None
    atr_curr = raw_atr if raw_atr is not None and raw_atr > 0 else None
    tick_vs_avg = None
    if has_enough_bars and "tick_count" in df.columns and len(df) >= 20:
        tick_series = pd.to_numeric(df["tick_count"], errors="coerce").dropna()
        if len(tick_series) >= 20:
            tick_avg = float(tick_series.tail(50).mean())
            tick_last = float(tick_series.iloc[-1])
            if tick_avg > 0 and tick_last > 0:
                tick_vs_avg = tick_last / tick_avg
    atr_pct = None
    if atr_curr is not None and "atr" in df.columns:
        try:
            val = float(rolling_percentile(df["atr"].dropna(), 0.5))
            if pd.notna(val) and val > 0:
                atr_pct = val
        except Exception:
            atr_pct = None

    def _hit_count(z: Zone, lookback: int = 200) -> int:
        if df.empty or "close" not in df.columns:
            return 0
        window = df.tail(lookback)
        if "high" in window.columns and "low" in window.columns:
            return int(((window["low"] <= z.upper) & (window["high"] >= z.lower)).sum())
        return int(((window["close"] >= z.lower) & (window["close"] <= z.upper)).sum())

    if zones and (not has_atr_col or (has_enough_bars and atr_curr is not None)):
        for z in zones:
            if z.kind == "fib":
                # Loại bỏ mức Fibonacci toán học khỏi danh sách pool thanh khoản
                continue
            if last_price is None:
                dist_abs = 0.0
            else:
                if last_price < z.lower:
                    dist_abs = z.lower - last_price
                elif last_price > z.upper:
                    dist_abs = last_price - z.upper
                else:
                    dist_abs = 0.0
            dist_atr = (dist_abs / atr_curr) if atr_curr and atr_curr > 0 else None
            if dist_atr is not None and dist_atr > 15.0:
                continue
            pools.append(
                LiquidityPool(
                    lower=float(z.lower),
                    upper=float(z.upper),
                    kind=z.kind,
                    bias=z.bias,
                    label=z.label or z.kind,
                    distance_abs=float(dist_abs),
                    distance_atr=dist_atr,
                    in_range=bool(last_price is not None and z.lower <= last_price <= z.upper),
                    hit_count=_hit_count(z),
                )
            )
        pools = sorted(pools, key=lambda p: p.distance_abs)

    state = LiquidityState(
        last_price=last_price,
        atr_current=atr_curr,
        atr_percentile=atr_pct,
        tick_vs_avg=tick_vs_avg,
        structure=None,
        timeframe=timeframe,
    )
    return pools, state
