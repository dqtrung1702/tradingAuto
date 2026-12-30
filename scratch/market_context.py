from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Literal

import numpy as np
import pandas as pd

from app.indicators import atr, rsi
from app.smc_strategy import Bias, confirmed_swings, determine_structure_bias

TrendPhaseType = Literal[
    "ACCUMULATION_COMPRESSION",
    "INITIATION",
    "EXPANSION",
    "EXHAUSTION_DISTRIBUTION",
]

BoxStatusType = Literal["ACTIVE", "BROKEN_UP", "BROKEN_DOWN"]

_TF_MINUTES: dict[str, float] = {
    "1min": 1.0,
    "3min": 3.0,
    "5min": 5.0,
    "9min": 9.0,
    "15min": 15.0,
    "20min": 20.0,
    "30min": 30.0,
    "45min": 45.0,
    "1h": 60.0,
    "2h": 120.0,
    "3h": 180.0,
    "4h": 240.0,
    "1d": 1440.0,
}


@dataclass(frozen=True)
class TrendOrigin:
    bias: Bias | None
    origin_price: float | None
    origin_time: pd.Timestamp | None
    origin_bar_idx: int | None
    choch_bar_idx: int | None
    leg_count: int
    dist_from_origin_atr: float
    origin_swept: bool
    provisional: bool


@dataclass(frozen=True)
class AccumulationBox:
    tf: str
    tf_minutes: float
    box_low: float
    box_high: float
    box_width_atr: float
    bar_count: int
    duration_minutes: float
    status: BoxStatusType
    breakout_bar_idx: int | None
    elapsed_since_breakout_mins: float
    effect_window_mins: float


@dataclass(frozen=True)
class LargestAccumulationContext:
    largest_box: AccumulationBox | None
    all_boxes: tuple[AccumulationBox, ...]
    price_inside_largest: bool
    in_effect_window: bool


@dataclass(frozen=True)
class MarketContextSnapshot:
    macro_bias: Bias | None
    setup_bias: Bias | None
    trigger_bias: Bias | None
    origin: TrendOrigin
    phase: TrendPhaseType
    ema21_stretch_atr: float
    has_exhaustion_div: bool
    accumulation: LargestAccumulationContext


@dataclass(frozen=True)
class ContextGateDecision:
    allowed: bool
    reason: str
    origin_ok: bool
    phase_ok: bool
    accum_ok: bool


def _tf_mins(tf: str) -> float:
    return _TF_MINUTES.get(tf, 15.0)


def _detect_trend_origin(
    macro_df: pd.DataFrame,
    macro_bias: Bias | None,
    *,
    swing_left: int = 2,
    lookback_bars: int = 320,
) -> TrendOrigin:
    if macro_df.empty or len(macro_df) < max(20, swing_left * 4) or macro_bias not in ("buy", "sell"):
        return TrendOrigin(
            bias=macro_bias,
            origin_price=None,
            origin_time=None,
            origin_bar_idx=None,
            choch_bar_idx=None,
            leg_count=0,
            dist_from_origin_atr=0.0,
            origin_swept=False,
            provisional=False,
        )

    sub = macro_df.tail(lookback_bars).reset_index(drop=True)
    closes = sub["close"].to_numpy(dtype=float)
    highs = sub["high"].to_numpy(dtype=float)
    lows = sub["low"].to_numpy(dtype=float)
    atr_arr = atr(sub, period=14).to_numpy(dtype=float)
    cur_atr = float(atr_arr[-1]) if len(atr_arr) and math.isfinite(atr_arr[-1]) and atr_arr[-1] > 0 else max(float(np.mean(highs - lows)), 1e-9)

    swings = confirmed_swings(sub, left=swing_left, right=swing_left)
    sh_list = [s for s in swings if s.kind == "high"]
    sl_list = [s for s in swings if s.kind == "low"]

    origin_price: float | None = None
    origin_idx: int | None = None
    choch_idx: int | None = None
    leg_count = 0
    provisional = False

    if macro_bias == "buy":
        last_opp_break = -1
        for i in range(len(sl_list)):
            sw = sl_list[i]
            after = closes[sw.index + 1 :]
            hits = np.where(after < sw.price)[0]
            if len(hits) > 0:
                last_opp_break = max(last_opp_break, sw.index + 1 + int(hits[-1]))

        search_start = max(0, last_opp_break - swing_left * 3) if last_opp_break >= 0 else 0
        bos_indices: list[int] = []
        for sh in sh_list:
            if sh.index < search_start:
                continue
            after = closes[sh.index + 1 :]
            hits = np.where(after > sh.price)[0]
            if len(hits) > 0:
                b_idx = sh.index + 1 + int(hits[0])
                if not bos_indices or b_idx > bos_indices[-1]:
                    bos_indices.append(b_idx)

        if bos_indices:
            choch_idx = bos_indices[0]
            leg_count = len(bos_indices)
            seg_start = max(0, search_start)
            seg_lows = lows[seg_start : choch_idx + 1]
            rel_min = int(np.argmin(seg_lows))
            origin_idx = seg_start + rel_min
            origin_price = float(lows[origin_idx])
        elif len(sl_list) >= 1:
            origin_idx = sl_list[-1].index
            origin_price = float(sl_list[-1].price)
            provisional = True
        else:
            origin_idx = int(np.argmin(lows))
            origin_price = float(lows[origin_idx])
            provisional = True

        origin_swept = bool(
            origin_idx is not None
            and origin_price is not None
            and np.any(lows[origin_idx + 1 :] < origin_price)
            and np.all(closes[origin_idx + 1 :] >= origin_price)
        )
        dist_atr = ((float(closes[-1]) - origin_price) / cur_atr) if origin_price is not None else 0.0
    else:
        last_opp_break = -1
        for i in range(len(sh_list)):
            sw = sh_list[i]
            after = closes[sw.index + 1 :]
            hits = np.where(after > sw.price)[0]
            if len(hits) > 0:
                last_opp_break = max(last_opp_break, sw.index + 1 + int(hits[-1]))

        search_start = max(0, last_opp_break - swing_left * 3) if last_opp_break >= 0 else 0
        bos_indices = []
        for sl in sl_list:
            if sl.index < search_start:
                continue
            after = closes[sl.index + 1 :]
            hits = np.where(after < sl.price)[0]
            if len(hits) > 0:
                b_idx = sl.index + 1 + int(hits[0])
                if not bos_indices or b_idx > bos_indices[-1]:
                    bos_indices.append(b_idx)

        if bos_indices:
            choch_idx = bos_indices[0]
            leg_count = len(bos_indices)
            seg_start = max(0, search_start)
            seg_highs = highs[seg_start : choch_idx + 1]
            rel_max = int(np.argmax(seg_highs))
            origin_idx = seg_start + rel_max
            origin_price = float(highs[origin_idx])
        elif len(sh_list) >= 1:
            origin_idx = sh_list[-1].index
            origin_price = float(sh_list[-1].price)
            provisional = True
        else:
            origin_idx = int(np.argmax(highs))
            origin_price = float(highs[origin_idx])
            provisional = True

        origin_swept = bool(
            origin_idx is not None
            and origin_price is not None
            and np.any(highs[origin_idx + 1 :] > origin_price)
            and np.all(closes[origin_idx + 1 :] <= origin_price)
        )
        dist_atr = ((origin_price - float(closes[-1])) / cur_atr) if origin_price is not None else 0.0

    origin_ts = pd.Timestamp(sub.iloc[origin_idx]["datetime"]) if origin_idx is not None and "datetime" in sub.columns else None
    return TrendOrigin(
        bias=macro_bias,
        origin_price=origin_price,
        origin_time=origin_ts,
        origin_bar_idx=origin_idx,
        choch_bar_idx=choch_idx,
        leg_count=leg_count,
        dist_from_origin_atr=round(dist_atr, 3),
        origin_swept=origin_swept,
        provisional=provisional,
    )


def _detect_accumulation_box_on_frame(
    df: pd.DataFrame,
    tf: str,
    *,
    min_bars: int = 12,
    max_scan_bars: int = 96,
    max_box_atr: float = 3.2,
) -> AccumulationBox | None:
    if df.empty or len(df) < min_bars + 15:
        return None
    sub = df.tail(max_scan_bars).reset_index(drop=True)
    n = len(sub)
    closes = sub["close"].to_numpy(dtype=float)
    highs = sub["high"].to_numpy(dtype=float)
    lows = sub["low"].to_numpy(dtype=float)
    atr_arr = atr(sub, period=14).to_numpy(dtype=float)
    cur_atr = float(atr_arr[-1]) if math.isfinite(atr_arr[-1]) and atr_arr[-1] > 0 else max(float(np.mean(highs - lows)), 1e-9)

    best_box: AccumulationBox | None = None
    tf_m = _tf_mins(tf)

    for end_idx in range(n - 1, min_bars - 2, -1):
        box_hi = float(np.max(highs[end_idx - min_bars + 1 : end_idx + 1]))
        box_lo = float(np.min(lows[end_idx - min_bars + 1 : end_idx + 1]))
        if (box_hi - box_lo) > max_box_atr * cur_atr:
            continue

        start_idx = end_idx - min_bars + 1
        while start_idx > 0:
            cand_hi = max(box_hi, float(highs[start_idx - 1]))
            cand_lo = min(box_lo, float(lows[start_idx - 1]))
            if (cand_hi - cand_lo) <= max_box_atr * cur_atr:
                box_hi = cand_hi
                box_lo = cand_lo
                start_idx -= 1
            else:
                break

        bar_cnt = end_idx - start_idx + 1
        if bar_cnt < min_bars:
            continue

        box_span = max(box_hi - box_lo, 1e-9)
        top_touches = int(np.sum(highs[start_idx : end_idx + 1] >= box_hi - 0.20 * box_span))
        bot_touches = int(np.sum(lows[start_idx : end_idx + 1] <= box_lo + 0.20 * box_span))
        if top_touches < 2 or bot_touches < 2:
            continue

        status: BoxStatusType = "ACTIVE"
        brk_idx: int | None = None
        for k in range(end_idx + 1, n):
            if closes[k] > box_hi:
                status = "BROKEN_UP"
                brk_idx = k
                break
            if closes[k] < box_lo:
                status = "BROKEN_DOWN"
                brk_idx = k
                break

        duration_mins = bar_cnt * tf_m
        elapsed_mins = ((n - 1 - brk_idx) * tf_m) if brk_idx is not None else 0.0
        effect_mins = min(2.0 * duration_mins, max(4.0 * tf_m, 0.5 * duration_mins))

        if status != "ACTIVE" and elapsed_mins > effect_mins:
            continue

        cand = AccumulationBox(
            tf=tf,
            tf_minutes=tf_m,
            box_low=round(box_lo, 6),
            box_high=round(box_hi, 6),
            box_width_atr=round(box_span / cur_atr, 3),
            bar_count=bar_cnt,
            duration_minutes=duration_mins,
            status=status,
            breakout_bar_idx=brk_idx,
            elapsed_since_breakout_mins=elapsed_mins,
            effect_window_mins=effect_mins,
        )
        if best_box is None or cand.duration_minutes > best_box.duration_minutes:
            best_box = cand
        break

    return best_box


def _classify_trend_phase(
    macro_df: pd.DataFrame,
    macro_bias: Bias | None,
    origin: TrendOrigin,
    largest_box: AccumulationBox | None,
    cur_price: float,
) -> tuple[TrendPhaseType, float, bool]:
    if macro_df.empty or len(macro_df) < 21:
        return "ACCUMULATION_COMPRESSION", 0.0, False

    closes = macro_df["close"].astype(float)
    e21 = float(closes.ewm(span=21, adjust=False).mean().iloc[-1])
    atr_val = float(atr(macro_df, period=14).iloc[-1])
    if not math.isfinite(atr_val) or atr_val <= 0:
        atr_val = max(float((macro_df["high"] - macro_df["low"]).mean()), 1e-9)

    if macro_bias == "buy":
        stretch_atr = (float(closes.iloc[-1]) - e21) / atr_val
    elif macro_bias == "sell":
        stretch_atr = (e21 - float(closes.iloc[-1])) / atr_val
    else:
        stretch_atr = 0.0

    has_div = False
    if len(macro_df) >= 35 and macro_bias in ("buy", "sell"):
        r_series = rsi(closes, period=14).to_numpy(dtype=float)
        h_arr = macro_df["high"].tail(30).to_numpy(dtype=float)
        l_arr = macro_df["low"].tail(30).to_numpy(dtype=float)
        r_tail = r_series[-30:]
        if np.all(np.isfinite(r_tail)):
            mid = len(r_tail) // 2
            if macro_bias == "buy":
                if np.max(h_arr[mid:]) > np.max(h_arr[:mid]) and np.max(r_tail[mid:]) < np.max(r_tail[:mid]) - 3.0:
                    has_div = True
            else:
                if np.min(l_arr[mid:]) < np.min(l_arr[:mid]) and np.min(r_tail[mid:]) > np.min(r_tail[:mid]) + 3.0:
                    has_div = True

    if macro_bias is None or (
        largest_box is not None
        and largest_box.status == "ACTIVE"
        and largest_box.box_low <= cur_price <= largest_box.box_high
        and origin.leg_count == 0
    ):
        return "ACCUMULATION_COMPRESSION", round(stretch_atr, 3), has_div

    exhaustion_signals = 0
    if stretch_atr > 2.2:
        exhaustion_signals += 1
    if has_div:
        exhaustion_signals += 1
    if origin.leg_count >= 3:
        exhaustion_signals += 1

    if origin.leg_count >= 3 and exhaustion_signals >= 2:
        return "EXHAUSTION_DISTRIBUTION", round(stretch_atr, 3), has_div

    if origin.leg_count <= 2 and abs(stretch_atr) <= 1.5:
        return "INITIATION", round(stretch_atr, 3), has_div

    return "EXPANSION", round(stretch_atr, 3), has_div


def analyze_market_context(
    trig_df: pd.DataFrame,
    setup_df: pd.DataFrame,
    macro_df: pd.DataFrame,
    *,
    trigger_tf: str,
    setup_tf: str,
    macro_tf: str,
    swing_left: int = 2,
    macro_swing_left: int | None = None,
) -> MarketContextSnapshot:
    m_left = int(macro_swing_left or swing_left)
    macro_bias = determine_structure_bias(macro_df.tail(80).reset_index(drop=True), left=m_left)
    setup_bias = determine_structure_bias(setup_df.tail(80).reset_index(drop=True), left=swing_left)
    trigger_bias = determine_structure_bias(trig_df.tail(80).reset_index(drop=True), left=swing_left)

    origin = _detect_trend_origin(macro_df, macro_bias, swing_left=max(3, m_left))

    boxes: list[AccumulationBox] = []
    for tf_name, frame in ((macro_tf, macro_df), (setup_tf, setup_df)):
        b = _detect_accumulation_box_on_frame(frame, tf_name, min_bars=14, max_box_atr=2.2)
        if b is not None:
            boxes.append(b)
    boxes.sort(key=lambda x: x.duration_minutes, reverse=True)
    largest_box = boxes[0] if boxes else None

    cur_price = float(trig_df["close"].iloc[-1]) if not trig_df.empty else 0.0
    price_inside = bool(
        largest_box is not None
        and largest_box.status == "ACTIVE"
        and largest_box.box_low <= cur_price <= largest_box.box_high
    )
    in_window = bool(
        largest_box is not None
        and largest_box.status != "ACTIVE"
        and largest_box.elapsed_since_breakout_mins <= largest_box.effect_window_mins
    )
    accum_ctx = LargestAccumulationContext(
        largest_box=largest_box,
        all_boxes=tuple(boxes),
        price_inside_largest=price_inside,
        in_effect_window=in_window,
    )

    phase, stretch_atr, has_div = _classify_trend_phase(
        macro_df, macro_bias, origin, largest_box, cur_price
    )

    return MarketContextSnapshot(
        macro_bias=macro_bias,
        setup_bias=setup_bias,
        trigger_bias=trigger_bias,
        origin=origin,
        phase=phase,
        ema21_stretch_atr=stretch_atr,
        has_exhaustion_div=has_div,
        accumulation=accum_ctx,
    )


def evaluate_flow_context_gate(
    snap: MarketContextSnapshot,
    *,
    poi_kind: str,
    side: str,
    trigger_tf: str,
    enable_origin_gate: bool = True,
    enable_phase_gate: bool = True,
    enable_accum_gate: bool = True,
    max_breakout_stretch_atr: float = 2.5,
) -> ContextGateDecision:
    origin_ok = True
    phase_ok = True
    accum_ok = True
    reasons: list[str] = []

    is_breakout = poi_kind in ("range_breakout", "liq_breakout")
    is_cont_dir = poi_kind in ("ema_pullback", "range_breakout", "liq_breakout")
    is_sweep_rev = poi_kind in ("sfp_sweep", "v_reversal_breakout", "swing_sweep_div")
    is_mean_rev = poi_kind == "range_mean_reversion"

    if enable_origin_gate and is_mean_rev and snap.origin.leg_count >= 1:
        origin_ok = False
        reasons.append(f"MEAN_REV_IN_TREND(legs={snap.origin.leg_count})")

    if enable_phase_gate and is_breakout:
        if snap.ema21_stretch_atr >= max_breakout_stretch_atr or snap.ema21_stretch_atr < 0.0:
            phase_ok = False
            reasons.append(f"BREAKOUT_STRETCH_OUT({snap.ema21_stretch_atr:.2f}ATR)")

    if enable_accum_gate and snap.accumulation.largest_box is not None:
        lbox = snap.accumulation.largest_box
        if is_sweep_rev:
            if lbox.status == "ACTIVE" and snap.accumulation.price_inside_largest:
                accum_ok = False
                reasons.append(f"SWEEP_INSIDE_TIGHT_BOX({lbox.tf}:{lbox.bar_count}b)")
            elif lbox.status in ("BROKEN_UP", "BROKEN_DOWN") and snap.accumulation.in_effect_window:
                brk_side = "buy" if lbox.status == "BROKEN_UP" else "sell"
                if side == brk_side:
                    accum_ok = False
                    reasons.append(f"SWEEP_ALIGN_BROKEN_BOX({lbox.tf}:{lbox.status})")
        elif is_cont_dir:
            if lbox.status in ("BROKEN_UP", "BROKEN_DOWN") and snap.accumulation.in_effect_window:
                brk_side = "buy" if lbox.status == "BROKEN_UP" else "sell"
                if side != brk_side:
                    accum_ok = False
                    reasons.append(f"CONT_COUNTER_BROKEN_BOX({lbox.tf}:{lbox.status})")

    allowed = origin_ok and phase_ok and accum_ok
    return ContextGateDecision(
        allowed=allowed,
        reason="|".join(reasons) if reasons else "OK",
        origin_ok=origin_ok,
        phase_ok=phase_ok,
        accum_ok=accum_ok,
    )
