
from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Literal
from zoneinfo import ZoneInfo

import pandas as pd
import numpy as np

from app.configs import MAX_COUNTER_EXT_POOL_SCORE, MIN_SWEEP_PENETRATION_ATR
from app.indicators import atr, rsi

NY_TZ = ZoneInfo("America/New_York")


Bias = Literal["buy", "sell"]
SwingKind = Literal["high", "low"]
ZoneKind = Literal[
    "order_block",
    "fvg",
    "sfp_sweep",
    "displacement_ob",
    "breaker_ob",
    "ifvg",
    "bpr_fvg",
    "displacement_fvg",
    "unicorn",
    "ict_2022",
    "silver_bullet",
    "ote_confluence",
]


@dataclass(frozen=True)
class SMCSwing:
    index: int
    price: float
    kind: SwingKind


@dataclass(frozen=True)
class SMCZone:
    lower: float
    upper: float
    side: Bias
    kind: ZoneKind
    formed_at: pd.Timestamp
    confirmed_at: pd.Timestamp | None = None

    @property
    def effective_confirmed_at(self) -> pd.Timestamp:
        return self.confirmed_at if self.confirmed_at is not None else self.formed_at


def confirmed_swings(
    frame: pd.DataFrame,
    left: int = 2,
    right: int = 2,
) -> list[SMCSwing]:
    n = len(frame)
    w = left + right + 1
    if n < w or left < 1 or right < 1:
        return []

    highs = frame["high"].to_numpy(dtype=float)
    lows = frame["low"].to_numpy(dtype=float)
    if not (np.isfinite(highs).all() and np.isfinite(lows).all()):
        swings_fb: list[SMCSwing] = []
        for index in range(left, n - right):
            high = float(highs[index])
            low = float(lows[index])
            if np.isfinite(high):
                h_nb = np.concatenate((highs[index - left : index], highs[index + 1 : index + right + 1]))
                if np.all(np.isfinite(h_nb)) and high > float(np.max(h_nb)):
                    swings_fb.append(SMCSwing(index=index, price=high, kind="high"))
            if np.isfinite(low):
                l_nb = np.concatenate((lows[index - left : index], lows[index + 1 : index + right + 1]))
                if np.all(np.isfinite(l_nb)) and low < float(np.min(l_nb)):
                    swings_fb.append(SMCSwing(index=index, price=low, kind="low"))
        swings_fb.sort(key=lambda swing: (swing.index, swing.kind))
        return swings_fb

    h_win = np.lib.stride_tricks.sliding_window_view(highs, w)
    l_win = np.lib.stride_tricks.sliding_window_view(lows, w)
    h_center = h_win[:, left]
    l_center = l_win[:, left]
    is_sh = (h_center > h_win[:, :left].max(axis=1)) & (h_center > h_win[:, left + 1 :].max(axis=1))
    is_sl = (l_center < l_win[:, :left].min(axis=1)) & (l_center < l_win[:, left + 1 :].min(axis=1))
    any_hit = np.flatnonzero(is_sh | is_sl)
    swings: list[SMCSwing] = []
    for k in any_hit.tolist():
        idx = k + left
        if is_sh[k]:
            swings.append(SMCSwing(index=idx, price=float(highs[idx]), kind="high"))
        if is_sl[k]:
            swings.append(SMCSwing(index=idx, price=float(lows[idx]), kind="low"))
    return swings


def determine_structure_bias(
    frame: pd.DataFrame,
    left: int = 2,
    right: int | None = None,
) -> Bias | None:
    r = left if right is None else right
    swings = confirmed_swings(frame, left=left, right=r)
    highs = [swing for swing in swings if swing.kind == "high"]
    lows = [swing for swing in swings if swing.kind == "low"]
    if len(highs) < 2 or len(lows) < 2:
        return None

    higher_highs = highs[-1].price > highs[-2].price
    lower_highs = highs[-1].price < highs[-2].price
    higher_lows = lows[-1].price > lows[-2].price
    lower_lows = lows[-1].price < lows[-2].price

    last_high = highs[-1]
    last_low = lows[-1]

    last_high_break = -1
    last_low_break = -1
    if "close" in frame.columns and not frame.empty:
        closes_arr = frame["close"].to_numpy(dtype=float)
        after_high = closes_arr[last_high.index + 1 :]
        after_low = closes_arr[last_low.index + 1 :]
        fin_high = np.isfinite(after_high)
        if fin_high.any() and math.isfinite(last_high.price):
            hi_mask = np.zeros(after_high.shape[0], dtype=bool)
            hi_mask[fin_high] = after_high[fin_high] > last_high.price
            hi_hits = np.flatnonzero(hi_mask)
            if hi_hits.size > 0:
                last_high_break = last_high.index + 1 + int(hi_hits[-1])
        fin_low = np.isfinite(after_low)
        if fin_low.any() and math.isfinite(last_low.price):
            lo_mask = np.zeros(after_low.shape[0], dtype=bool)
            lo_mask[fin_low] = after_low[fin_low] < last_low.price
            lo_hits = np.flatnonzero(lo_mask)
            if lo_hits.size > 0:
                last_low_break = last_low.index + 1 + int(lo_hits[-1])

    if higher_highs and higher_lows:
        if last_low_break >= 0 and last_low_break > last_high_break:
            return "sell"
        return "buy"

    if lower_highs and lower_lows:
        if last_high_break >= 0 and last_high_break > last_low_break:
            return "buy"
        return "sell"

    if lower_highs and higher_lows:
        if last_high_break >= 0 and last_high_break > last_low_break:
            return "buy"
        if last_low_break >= 0 and last_low_break > last_high_break:
            return "sell"
        return None

    if higher_highs and lower_lows:
        if last_high_break >= 0 and last_high_break > last_low_break:
            return "buy"
        if last_low_break >= 0 and last_low_break > last_high_break:
            return "sell"
        if last_high.index > last_low.index:
            return "buy"
        if last_low.index > last_high.index:
            return "sell"

    return None


def determine_h4_bias(frame: pd.DataFrame, **kwargs) -> Bias | None:
    return determine_structure_bias(frame, **kwargs)


def determine_h1_bias(frame: pd.DataFrame, **kwargs) -> Bias | None:
    return determine_structure_bias(frame, **kwargs)


def find_fvgs(frame: pd.DataFrame, side: Bias) -> list[SMCZone]:
    if len(frame) < 3:
        return []
    highs = frame["high"].to_numpy(float)
    lows = frame["low"].to_numpy(float)
    dts = list(frame["datetime"])
    zones: list[SMCZone] = []
    for index in range(len(frame) - 2):
        if side == "buy" and lows[index + 2] > highs[index]:
            lower, upper = float(highs[index]), float(lows[index + 2])
        elif side == "sell" and highs[index + 2] < lows[index]:
            lower, upper = float(highs[index + 2]), float(lows[index])
        else:
            continue
        if not (math.isfinite(lower) and math.isfinite(upper)):
            continue
        zones.append(
            SMCZone(
                lower=lower,
                upper=upper,
                side=side,
                kind="fvg",
                formed_at=pd.Timestamp(dts[index + 2]),
            )
        )
    return zones


def find_order_blocks(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    right: int | None = None,
) -> list[SMCZone]:
    if frame.empty:
        return []
    break_kind: SwingKind = "high" if side == "buy" else "low"
    zones: list[SMCZone] = []
    processed_swings: set[int] = set()
    r = left if right is None else right
    all_swings = [
        s for s in confirmed_swings(frame, left=left, right=r)
        if s.kind == break_kind
    ]
    if not all_swings:
        return []

    opens = frame["open"].to_numpy(float)
    highs = frame["high"].to_numpy(float)
    lows = frame["low"].to_numpy(float)
    closes = frame["close"].to_numpy(float)
    dts = list(frame["datetime"])

    sw_ptr = 0
    n_sw = len(all_swings)
    for break_index in range(len(frame)):
        while sw_ptr < n_sw and all_swings[sw_ptr].index + r <= break_index:
            sw_ptr += 1
        if sw_ptr == 0:
            continue
        broken_swing = all_swings[sw_ptr - 1]
        if broken_swing.index in processed_swings:
            continue
        close = float(closes[break_index])
        if not math.isfinite(close) or (side == "buy" and close <= broken_swing.price) or (
            side == "sell" and close >= broken_swing.price
        ):
            continue

        processed_swings.add(broken_swing.index)
        source_index = None
        for index in range(break_index - 1, broken_swing.index, -1):
            is_opposite = (
                closes[index] < opens[index]
                if side == "buy"
                else closes[index] > opens[index]
            )
            if is_opposite:
                source_index = index
                break
        if source_index is None:
            continue
        ob_lo = float(lows[source_index])
        ob_hi = float(highs[source_index])
        if not (math.isfinite(ob_lo) and math.isfinite(ob_hi)):
            continue

        zones.append(
            SMCZone(
                lower=ob_lo,
                upper=ob_hi,
                side=side,
                kind="order_block",
                formed_at=pd.Timestamp(dts[source_index]),
                confirmed_at=pd.Timestamp(dts[break_index]),
            )
        )

    return zones


def find_unbroken_order_blocks(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    right: int | None = None,
) -> list[SMCZone]:
    obs = find_order_blocks(frame, side, left=left, right=right)
    if not obs or frame.empty or "datetime" not in frame.columns:
        return obs
    times = pd.to_datetime(frame["datetime"], utc=True, errors="coerce")
    closes = frame["close"].to_numpy(dtype=float)
    valid_t = ~times.isna()
    if not bool(valid_t.all()):
        times = times.loc[valid_t]
        closes = closes[valid_t.to_numpy(dtype=bool)]
    if times.empty:
        return list(obs)
    times_ns = times.dt.as_unit("ns").astype("int64").to_numpy(dtype=np.int64)
    is_sorted = bool(times_ns.size <= 1 or np.all(times_ns[1:] >= times_ns[:-1]))
    kept: list[SMCZone] = []
    for ob in obs:
        ref_ts = ob.effective_confirmed_at
        if ref_ts is None:
            kept.append(ob)
            continue
        ob_ts = pd.to_datetime(ref_ts, utc=True, errors="coerce")
        if pd.isna(ob_ts):
            kept.append(ob)
            continue
        ob_ns = int(ob_ts.as_unit("ns").value)
        if is_sorted:
            idx_after = int(np.searchsorted(times_ns, ob_ns, side="right"))
            after_c = closes[idx_after:]
        else:
            after_c = closes[times_ns > ob_ns]
        if after_c.size > 0:
            if side == "buy" and (after_c < ob.lower).any():
                continue
            if side == "sell" and (after_c > ob.upper).any():
                continue
        kept.append(ob)
    return kept


def find_displacement_order_blocks(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    min_body_atr: float = 1.0,
) -> list[SMCZone]:
    obs = find_order_blocks(frame, side, left=left)
    if not obs or len(frame) < 14:
        return []
    atr_arr = atr(frame, period=14).to_numpy(dtype=float)
    bodies = np.abs(frame["close"].to_numpy(dtype=float) - frame["open"].to_numpy(dtype=float))
    n_len = len(frame)
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
    out: list[SMCZone] = []
    for ob in obs:
        idx = dt_to_idx.get(pd.Timestamp(ob.formed_at))
        if idx is None:
            continue
        cur_atr = float(atr_arr[idx])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        hi_i = min(n_len, idx + 3)
        max_body = float(np.max(bodies[idx:hi_i]))
        if max_body >= min_body_atr * cur_atr:
            out.append(
                SMCZone(
                    lower=ob.lower,
                    upper=ob.upper,
                    side=side,
                    kind="displacement_ob",
                    formed_at=ob.formed_at,
                    confirmed_at=ob.confirmed_at,
                )
            )
    return out


def find_breaker_blocks(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    max_lookforward: int = 30,
) -> list[SMCZone]:
    opp_side: Bias = "sell" if side == "buy" else "buy"
    opp_obs = find_order_blocks(frame, opp_side, left=left)
    if not opp_obs or frame.empty:
        return []
    closes = frame["close"].to_numpy(dtype=float)
    dts = list(frame["datetime"])
    n_len = len(frame)
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(dts)}
    out: list[SMCZone] = []
    for oob in opp_obs:
        o_idx = dt_to_idx.get(pd.Timestamp(oob.effective_confirmed_at))
        if o_idx is None:
            continue
        hi_j = min(n_len, o_idx + max_lookforward)
        if o_idx + 1 >= hi_j:
            continue
        sub_c = closes[o_idx + 1 : hi_j]
        hit_mask = (sub_c > oob.upper) if side == "buy" else (sub_c < oob.lower)
        if hit_mask.any():
            j = o_idx + 1 + int(np.flatnonzero(hit_mask)[0])
            out.append(
                SMCZone(
                    lower=oob.lower,
                    upper=oob.upper,
                    side=side,
                    kind="breaker_ob",
                    formed_at=pd.Timestamp(dts[j]),
                )
            )
    out.sort(key=lambda z: z.formed_at)
    return out


def find_inversion_fvgs(
    frame: pd.DataFrame,
    side: Bias,
    max_lookforward: int = 25,
) -> list[SMCZone]:
    opp_side: Bias = "sell" if side == "buy" else "buy"
    opp_fvgs = find_fvgs(frame, opp_side)
    if not opp_fvgs or frame.empty:
        return []
    closes = frame["close"].to_numpy(dtype=float)
    dts = list(frame["datetime"])
    n_len = len(frame)
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(dts)}
    out: list[SMCZone] = []
    for oz in opp_fvgs:
        o_idx = dt_to_idx.get(pd.Timestamp(oz.formed_at))
        if o_idx is None:
            continue
        hi_j = min(n_len, o_idx + max_lookforward)
        if o_idx + 1 >= hi_j:
            continue
        sub_c = closes[o_idx + 1 : hi_j]
        hit_mask = (sub_c > oz.upper) if side == "buy" else (sub_c < oz.lower)
        if hit_mask.any():
            j = o_idx + 1 + int(np.flatnonzero(hit_mask)[0])
            out.append(
                SMCZone(
                    lower=oz.lower,
                    upper=oz.upper,
                    side=side,
                    kind="ifvg",
                    formed_at=pd.Timestamp(dts[j]),
                )
            )
    out.sort(key=lambda z: z.formed_at)
    return out


def find_bpr_fvgs(
    frame: pd.DataFrame,
    side: Bias,
    max_gap_bars: int = 15,
) -> list[SMCZone]:
    fvgs = find_fvgs(frame, side)
    opp_side: Bias = "sell" if side == "buy" else "buy"
    opp_fvgs = find_fvgs(frame, opp_side)
    if not fvgs or not opp_fvgs or frame.empty:
        return []
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
    out: list[SMCZone] = []
    for z in fvgs:
        idx = dt_to_idx.get(pd.Timestamp(z.formed_at))
        if idx is None:
            continue
        for oz in opp_fvgs:
            o_idx = dt_to_idx.get(pd.Timestamp(oz.formed_at))
            if o_idx is not None and 0 < (idx - o_idx) <= max_gap_bars and min(z.upper, oz.upper) >= max(z.lower, oz.lower):
                out.append(
                    SMCZone(
                        lower=max(z.lower, oz.lower),
                        upper=min(z.upper, oz.upper),
                        side=side,
                        kind="bpr_fvg",
                        formed_at=z.formed_at,
                    )
                )
                break
    return out


def find_displacement_fvgs(
    frame: pd.DataFrame,
    side: Bias,
    min_body_atr: float = 1.0,
    min_gap_atr: float = 0.25,
    *,
    fvgs: list[SMCZone] | None = None,
    atr_series: pd.Series | None = None,
) -> list[SMCZone]:
    fvgs = find_fvgs(frame, side) if fvgs is None else fvgs
    if not fvgs or len(frame) < 14:
        return []
    atr_arr = (atr(frame, period=14) if atr_series is None else atr_series).to_numpy(dtype=float)
    bodies = np.abs(frame["close"].to_numpy(dtype=float) - frame["open"].to_numpy(dtype=float))
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
    out: list[SMCZone] = []
    for z in fvgs:
        idx = dt_to_idx.get(pd.Timestamp(z.formed_at))
        if idx is None or idx < 2:
            continue
        cur_atr = float(atr_arr[idx])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        mid_body = float(bodies[idx - 1])
        gap_size = z.upper - z.lower
        if mid_body >= min_body_atr * cur_atr and gap_size >= min_gap_atr * cur_atr:
            out.append(
                SMCZone(
                    lower=z.lower,
                    upper=z.upper,
                    side=side,
                    kind="displacement_fvg",
                    formed_at=z.formed_at,
                )
            )
    return out


def find_unicorn_zones(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    min_overlap_atr: float = 0.15,
) -> list[SMCZone]:
    breakers = find_breaker_blocks(frame, side, left=left)
    fvgs = find_fvgs(frame, side)
    if not breakers or not fvgs or frame.empty:
        return []
    atr_s = atr(frame, period=14)
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
    out: list[SMCZone] = []
    for br in breakers:
        ov = next(
            (fg for fg in reversed(fvgs) if fg.lower <= br.upper and fg.upper >= br.lower),
            None,
        )
        if ov is None:
            continue
        formed_at = max(pd.Timestamp(br.formed_at), pd.Timestamp(ov.formed_at))
        idx = dt_to_idx.get(formed_at)
        local_atr = 0.0
        if idx is not None and idx < len(atr_s) and pd.notna(atr_s.iloc[idx]):
            local_atr = float(atr_s.iloc[idx])
        if not math.isfinite(local_atr) or local_atr <= 0:
            if idx is not None:
                local_atr = float(frame.iloc[idx]["high"]) - float(frame.iloc[idx]["low"])
        ov_lo = max(br.lower, ov.lower)
        ov_hi = min(br.upper, ov.upper)
        if local_atr > 0 and (ov_hi - ov_lo) >= min_overlap_atr * local_atr:
            z_lo, z_hi = ov_lo, ov_hi
        else:
            z_lo, z_hi = br.lower, br.upper
        out.append(
            SMCZone(
                lower=float(z_lo),
                upper=float(z_hi),
                side=side,
                kind="unicorn",
                formed_at=formed_at,
            )
        )
    out.sort(key=lambda z: z.formed_at)
    return out


def find_ict_2022_zones(
    trigger_frame: pd.DataFrame,
    setup_frame: pd.DataFrame,
    side: Bias,
    swing_left: int = 3,
    lookback_bars: int = 10,
    max_fvg_age_bars: int = 6,
) -> list[SMCZone]:
    if (
        len(trigger_frame) < max(lookback_bars + 2, max_fvg_age_bars + 2, 14)
        or len(setup_frame) < swing_left * 2 + 2
    ):
        return []
    h_sw = confirmed_swings(
        setup_frame.tail(48).reset_index(drop=True),
        left=swing_left,
        right=swing_left,
    )
    if not h_sw:
        return []
    sw_kind: SwingKind = "low" if side == "buy" else "high"
    rel_sw = [s for s in h_sw if s.kind == sw_kind]
    if not rel_sw:
        return []
    target_lvl = rel_sw[-1].price
    t_highs = trigger_frame["high"].to_numpy(float)
    t_lows = trigger_frame["low"].to_numpy(float)
    t_closes = trigger_frame["close"].to_numpy(float)
    if side == "buy":
        if not (float(np.min(t_lows[-lookback_bars - 1 : -1])) < target_lvl and float(t_closes[-1]) > target_lvl):
            return []
    else:
        if not (float(np.max(t_highs[-lookback_bars - 1 : -1])) > target_lvl and float(t_closes[-1]) < target_lvl):
            return []
    t_win = trigger_frame.tail(21).reset_index(drop=True)
    fvgs = find_fvgs(t_win, side)
    if not fvgs:
        return []
    min_ts = pd.Timestamp(trigger_frame.iloc[-1 - max_fvg_age_bars]["datetime"])
    out = [
        SMCZone(
            lower=z.lower,
            upper=z.upper,
            side=side,
            kind="ict_2022",
            formed_at=z.formed_at,
        )
        for z in fvgs
        if pd.Timestamp(z.formed_at) >= min_ts
    ]
    out.sort(key=lambda z: z.formed_at)
    return out


def check_silver_bullet_killzone(
    bar_close_utc: pd.Timestamp,
    window_mode: str = "ldn_nyam_90m",
) -> tuple[str | None, int]:
    if bar_close_utc is None:
        return None, 0
    ts = pd.Timestamp(bar_close_utc)
    if pd.isna(ts):
        return None, 0
    ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    ny_ts = ts.tz_convert(NY_TZ)
    ny_min = int(ny_ts.hour) * 60 + int(ny_ts.minute)
    day_id = int(ny_ts.year) * 10000 + int(ny_ts.month) * 100 + int(ny_ts.day)
    if window_mode == "ny_am_only":
        return ("NY_AM", day_id) if 600 <= ny_min <= 660 else (None, day_id)
    if window_mode == "ldn_nyam_60m":
        if 180 <= ny_min <= 240:
            return "LDN", day_id
        if 600 <= ny_min <= 660:
            return "NY_AM", day_id
        return None, day_id
    if window_mode == "ldn_nyam_nypm_60m":
        if 180 <= ny_min <= 240:
            return "LDN", day_id
        if 600 <= ny_min <= 660:
            return "NY_AM", day_id
        if 840 <= ny_min <= 900:
            return "NY_PM", day_id
        return None, day_id
    if window_mode == "ldn_nyam_90m":
        if 180 <= ny_min <= 270:
            return "LDN", day_id
        if 570 <= ny_min <= 660:
            return "NY_AM", day_id
        return None, day_id
    return None, day_id


def find_silver_bullet_zones(
    trigger_frame: pd.DataFrame,
    setup_frame: pd.DataFrame,
    side: Bias,
    *,
    bar_close_utc: pd.Timestamp | None = None,
    trigger_delta: pd.Timedelta | None = None,
    swing_left: int = 2,
    disp_mult: float = 0.45,
    min_fvg_atr: float = 0.10,
    raid_lookback_bars: int = 16,
    window_mode: str = "ldn_nyam_90m",
) -> tuple[list[SMCZone], str | None, int]:
    n = len(trigger_frame)
    if n < max(24, raid_lookback_bars + 2) or len(setup_frame) < swing_left * 2 + 2:
        return [], None, 0
    dts_open = pd.to_datetime(trigger_frame["datetime"], utc=True)
    if trigger_delta is None:
        trigger_delta = (dts_open.iloc[-1] - dts_open.iloc[-2]) if n >= 2 else pd.Timedelta(minutes=5)
    if pd.isna(trigger_delta) or trigger_delta <= pd.Timedelta(0):
        trigger_delta = pd.Timedelta(minutes=5)
    eff_bc = (
        (pd.Timestamp(bar_close_utc).tz_localize("UTC") if pd.Timestamp(bar_close_utc).tzinfo is None else pd.Timestamp(bar_close_utc).tz_convert("UTC"))
        if bar_close_utc is not None
        else (dts_open.iloc[-1] + trigger_delta)
    )
    kz, day_id = check_silver_bullet_killzone(eff_bc, window_mode=window_mode)
    if kz is None:
        return [], None, day_id

    atr_s = atr(trigger_frame, period=14)
    cur_atr = float(atr_s.iloc[-1]) if not atr_s.empty and pd.notna(atr_s.iloc[-1]) else 0.0
    if not math.isfinite(cur_atr) or cur_atr <= 0:
        return [], kz, day_id

    t_opens = trigger_frame["open"].to_numpy(float)
    t_highs = trigger_frame["high"].to_numpy(float)
    t_lows = trigger_frame["low"].to_numpy(float)
    t_closes = trigger_frame["close"].to_numpy(float)
    last_o, last_c = float(t_opens[-1]), float(t_closes[-1])
    if (side == "buy" and last_c <= last_o) or (side == "sell" and last_c >= last_o):
        return [], kz, day_id
    if abs(last_c - last_o) / cur_atr + 1e-9 < float(disp_mult):
        return [], kz, day_id

    bars_per_14h = max(24, int(pd.Timedelta(hours=14) / trigger_delta))
    scan_lo = max(0, n - 1 - bars_per_14h)
    sub_cls = (dts_open.iloc[scan_lo:] + trigger_delta).dt.tz_convert(NY_TZ)
    sub_mins = (sub_cls.dt.hour.to_numpy(np.int32) * 60) + sub_cls.dt.minute.to_numpy(np.int32)
    sub_ord = (
        sub_cls.dt.year.to_numpy(np.int32) * 10000
        + sub_cls.dt.month.to_numpy(np.int32) * 100
        + sub_cls.dt.day.to_numpy(np.int32)
    )
    if kz == "LDN":
        prev_ords = sub_ord[sub_ord < day_id]
        if len(prev_ords) > 0:
            latest_prev_ord = int(prev_ords.max())
            comb = ((sub_ord == day_id) & (sub_mins < 180)) | ((sub_ord == latest_prev_ord) & (sub_mins >= 1080))
        else:
            comb = (sub_ord == day_id) & (sub_mins < 180)
    elif kz == "NY_AM":
        comb = (sub_ord == day_id) & (sub_mins >= 120) & (sub_mins < 570)
    else:
        comb = (sub_ord == day_id) & (sub_mins >= 510) & (sub_mins < 810)

    prior_session_hi: float | None = None
    prior_session_lo: float | None = None
    if int(comb.sum()) >= 6:
        prior_session_hi = float(np.max(t_highs[scan_lo:][comb]))
        prior_session_lo = float(np.min(t_lows[scan_lo:][comb]))

    raid_lo_idx = max(0, n - 1 - int(raid_lookback_bars))
    recent_min_low = float(np.min(t_lows[raid_lo_idx:]))
    recent_max_high = float(np.max(t_highs[raid_lo_idx:]))

    raided = False
    if side == "buy" and prior_session_lo is not None and recent_min_low < prior_session_lo and last_c > prior_session_lo:
        raided = True
    elif side == "sell" and prior_session_hi is not None and recent_max_high > prior_session_hi and last_c < prior_session_hi:
        raided = True
    if not raided:
        s_sw = confirmed_swings(setup_frame.tail(48).reset_index(drop=True), left=swing_left, right=swing_left)
        sw_kind: SwingKind = "low" if side == "buy" else "high"
        rel_sw = [s for s in s_sw if s.kind == sw_kind]
        if rel_sw:
            lvl = float(rel_sw[-1].price)
            if side == "buy" and recent_min_low < lvl and last_c > lvl:
                raided = True
            elif side == "sell" and recent_max_high > lvl and last_c < lvl:
                raided = True
    if not raided:
        return [], kz, day_id

    min_k = max(0, n - 13)
    valid_fvgs: list[SMCZone] = []
    for k in range(min_k, n - 2):
        if side == "buy" and t_lows[k + 2] > t_highs[k]:
            lo_px, hi_px = float(t_highs[k]), float(t_lows[k + 2])
            if (hi_px - lo_px) < float(min_fvg_atr) * cur_atr:
                continue
            if k + 3 < n and (t_closes[k + 3 :] < lo_px).any():
                continue
            valid_fvgs.append(
                SMCZone(
                    lower=lo_px,
                    upper=hi_px,
                    side="buy",
                    kind="silver_bullet",
                    formed_at=pd.Timestamp(dts_open.iloc[k + 2]),
                )
            )
        elif side == "sell" and t_highs[k + 2] < t_lows[k]:
            lo_px, hi_px = float(t_highs[k + 2]), float(t_lows[k])
            if (hi_px - lo_px) < float(min_fvg_atr) * cur_atr:
                continue
            if k + 3 < n and (t_closes[k + 3 :] > hi_px).any():
                continue
            valid_fvgs.append(
                SMCZone(
                    lower=lo_px,
                    upper=hi_px,
                    side="sell",
                    kind="silver_bullet",
                    formed_at=pd.Timestamp(dts_open.iloc[k + 2]),
                )
            )
    if not valid_fvgs:
        return [], kz, day_id

    if not has_mss_displacement(
        trigger_frame.tail(45).reset_index(drop=True),
        side,
        displacement_atr=float(disp_mult),
        swing_window=int(swing_left),
    ):
        return [], kz, day_id

    valid_fvgs.sort(key=lambda z: pd.Timestamp(z.formed_at))
    return [valid_fvgs[-1]], kz, day_id


def find_ote_confluence_zones(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    *,
    min_leg_atr: float = 1.8,
    ote_low_fib: float = 0.618,
    ote_high_fib: float = 0.79,
    include_ifvg: bool = True,
) -> list[SMCZone]:
    m = len(frame)
    if m < max(25, left * 4 + 5):
        return []
    swings = confirmed_swings(frame, left=left, right=left)
    if len(swings) < 3:
        return []
    highs = frame["high"].to_numpy(float)
    lows = frame["low"].to_numpy(float)
    closes = frame["close"].to_numpy(float)
    dts = pd.to_datetime(frame["datetime"], utc=True).reset_index(drop=True)
    atr_s = atr(frame, period=14).to_numpy(float)
    cur_atr = float(atr_s[-1]) if math.isfinite(atr_s[-1]) and atr_s[-1] > 0 else float(highs[-1] - lows[-1])
    if not math.isfinite(cur_atr) or cur_atr <= 0:
        return []

    target_kind: SwingKind = "high" if side == "buy" else "low"
    opp_kind: SwingKind = "low" if side == "buy" else "high"
    rel_sw = [s for s in swings if s.kind == target_kind]
    opp_sw = [s for s in swings if s.kind == opp_kind]
    if not rel_sw or not opp_sw:
        return []

    valid_legs: list[tuple[int, int, float, float]] = []
    for sh in reversed(rel_sw[-6:]):
        prior_opps = [o for o in opp_sw if o.index < sh.index]
        if not prior_opps:
            continue
        prev_opp = prior_opps[-1]
        after_cl = closes[sh.index + 1 :]
        brk_hits = np.flatnonzero(after_cl > sh.price if side == "buy" else after_cl < sh.price)
        if brk_hits.size == 0:
            continue
        b_idx = sh.index + 1 + int(brk_hits[0])
        if b_idx >= m - 1:
            continue
        if side == "buy":
            orig_slice = lows[prev_opp.index : b_idx + 1]
            if not np.any(np.isfinite(orig_slice)):
                continue
            orig_sub_idx = prev_opp.index + int(np.nanargmin(orig_slice))
            l0 = float(lows[orig_sub_idx])
            if not math.isfinite(l0):
                continue
            if (closes[b_idx + 1 :] < l0).any():
                continue
            peak_slice = highs[b_idx:]
            if not np.any(np.isfinite(peak_slice)):
                continue
            peak_idx = b_idx + int(np.nanargmax(peak_slice))
            h1 = float(highs[peak_idx])
            if not math.isfinite(h1):
                continue
            if (h1 - l0) < float(min_leg_atr) * cur_atr:
                continue
            valid_legs.append((orig_sub_idx, max(b_idx, peak_idx), l0, h1))
        else:
            orig_slice = highs[prev_opp.index : b_idx + 1]
            if not np.any(np.isfinite(orig_slice)):
                continue
            orig_sub_idx = prev_opp.index + int(np.nanargmax(orig_slice))
            h0 = float(highs[orig_sub_idx])
            if not math.isfinite(h0):
                continue
            if (closes[b_idx + 1 :] > h0).any():
                continue
            trough_slice = lows[b_idx:]
            if not np.any(np.isfinite(trough_slice)):
                continue
            trough_idx = b_idx + int(np.nanargmin(trough_slice))
            l1 = float(lows[trough_idx])
            if not math.isfinite(l1):
                continue
            if (h0 - l1) < float(min_leg_atr) * cur_atr:
                continue
            valid_legs.append((orig_sub_idx, max(b_idx, trough_idx), h0, l1))
        if len(valid_legs) >= 2:
            break

    if not valid_legs:
        return []

    pois: list[SMCZone] = [*find_order_blocks(frame, side, left=left), *find_fvgs(frame, side)]
    if include_ifvg:
        pois.extend(find_inversion_fvgs(frame, side))
    if not pois:
        return []

    time_to_idx = {pd.Timestamp(t): idx for idx, t in enumerate(dts)}
    out: list[SMCZone] = []
    for bos_origin_idx, bos_break_idx, anchor_origin_px, anchor_peak_px in valid_legs:
        span = abs(anchor_peak_px - anchor_origin_px)
        if side == "buy":
            ote_lo = anchor_peak_px - float(ote_high_fib) * span
            ote_hi = anchor_peak_px - float(ote_low_fib) * span
        else:
            ote_lo = anchor_peak_px + float(ote_low_fib) * span
            ote_hi = anchor_peak_px + float(ote_high_fib) * span

        origin_dt = dts.iloc[bos_origin_idx]
        for pz in pois:
            if not (math.isfinite(pz.lower) and math.isfinite(pz.upper)):
                continue
            c_ts = pd.Timestamp(pz.effective_confirmed_at)
            c_ts = c_ts.tz_localize("UTC") if c_ts.tzinfo is None else c_ts.tz_convert("UTC")
            f_ts = pd.Timestamp(pz.formed_at)
            f_ts = f_ts.tz_localize("UTC") if f_ts.tzinfo is None else f_ts.tz_convert("UTC")
            if f_ts < origin_dt:
                continue
            c_idx = time_to_idx.get(c_ts, -1)
            if c_idx < 0:
                c_idx = int(dts.searchsorted(c_ts, side="right")) - 1
            if c_idx < 0 or c_idx >= m - 1:
                continue
            after_cl = closes[c_idx + 1 :]
            if (side == "buy" and (after_cl < pz.lower).any()) or (side == "sell" and (after_cl > pz.upper).any()):
                continue
            if pz.upper < ote_lo - 0.05 * cur_atr or pz.lower > ote_hi + 0.05 * cur_atr:
                continue
            ov_lo = max(ote_lo, pz.lower)
            ov_hi = min(ote_hi, pz.upper)
            if ov_hi <= ov_lo:
                z_lo, z_hi = ote_lo, ote_hi
            else:
                z_lo = min(ov_lo, pz.lower) if side == "buy" else ov_lo
                z_hi = ov_hi if side == "buy" else max(ov_hi, pz.upper)
                if side == "buy" and z_lo < anchor_origin_px:
                    z_lo = max(anchor_origin_px, ov_lo)
                elif side == "sell" and z_hi > anchor_origin_px:
                    z_hi = min(anchor_origin_px, ov_hi)
            if not (math.isfinite(z_lo) and math.isfinite(z_hi)) or z_hi <= z_lo:
                continue
            conf_dt = max(c_ts, dts.iloc[bos_break_idx])
            out.append(
                SMCZone(
                    lower=float(z_lo),
                    upper=float(z_hi),
                    side=side,
                    kind="ote_confluence",
                    formed_at=f_ts,
                    confirmed_at=conf_dt,
                )
            )
    out.sort(key=lambda z: pd.Timestamp(z.effective_confirmed_at))
    return out


def detect_poi_zones_by_kind(
    frame: pd.DataFrame,
    side: Bias,
    poi_kind: str,
    left: int = 2,
) -> list[SMCZone]:
    if poi_kind == "displacement_ob":
        return find_displacement_order_blocks(frame, side, left=left)
    if poi_kind == "breaker_ob":
        return find_breaker_blocks(frame, side, left=left)
    if poi_kind == "ifvg":
        return find_inversion_fvgs(frame, side)
    if poi_kind == "bpr_fvg":
        return find_bpr_fvgs(frame, side)
    if poi_kind == "displacement_fvg":
        return find_displacement_fvgs(frame, side)
    if poi_kind == "unicorn":
        return find_unicorn_zones(frame, side, left=left)
    if poi_kind == "ote_confluence":
        return find_ote_confluence_zones(frame, side, left=left)
    if poi_kind in ("fvg", "fvg_only"):
        return find_fvgs(frame, side)
    if poi_kind in ("order_block", "ob_only"):
        return find_order_blocks(frame, side, left=left)
    if poi_kind == "ob_and_fvg":
        combined = [*find_order_blocks(frame, side, left=left), *find_fvgs(frame, side)]
        combined.sort(key=lambda z: pd.Timestamp(z.formed_at))
        return combined
    return []


@dataclass(frozen=True)
class EnrichedPOI:

    zone: SMCZone
    width_atr: float
    has_imbalance_or_disp: bool
    has_ob_fvg_overlap: bool
    dr_pos: float
    prior_touches: int
    deep_mitigated: bool


X1_COMPOSITE_ZONE_KINDS: tuple[str, ...] = (
    "order_block",
    "breaker_ob",
    "ifvg",
    "displacement_fvg",
)


def allowed_l1_zone_kinds(*, ob_only: bool, composite_poi: bool = False) -> set[str] | None:
    if composite_poi:
        return set(X1_COMPOSITE_ZONE_KINDS)
    if ob_only:
        return {"order_block"}
    return None


def find_institutional_pois(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    *,
    strong_ob_only: bool = True,
    composite_poi: bool = False,
    max_prior_touches: int = 2,
    reject_deep_mitigated: bool = False,
    is_counter_local: bool = False,
    discount_pullback_cap: float = 0.55,
) -> list[EnrichedPOI]:
    n = len(frame)
    if n < 5:
        return []

    sub = frame.tail(65).reset_index(drop=True) if n > 65 else frame.reset_index(drop=True)
    m = len(sub)
    atr_series = atr(sub, period=14).to_numpy(float) if m >= 14 else (sub["high"] - sub["low"]).to_numpy(float)
    valid_atrs = atr_series[pd.notna(atr_series) & (atr_series > 0)]
    fallback_atr = float(valid_atrs[-1]) if len(valid_atrs) > 0 else _safe_fallback_atr(sub["high"].to_numpy(float), sub["low"].to_numpy(float))

    dr_win = sub.tail(45)
    dr_hi = float(dr_win["high"].max())
    dr_lo = float(dr_win["low"].min())
    if not (math.isfinite(dr_hi) and math.isfinite(dr_lo)):
        return []
    dr_span = max(dr_hi - dr_lo, 1e-9)

    raw_fvgs = find_fvgs(sub, side)
    all_swings = confirmed_swings(sub, left=left, right=left)

    raw_times = [pd.Timestamp(ts) for ts in sub["datetime"]]
    highs = sub["high"].to_numpy(float)
    lows = sub["low"].to_numpy(float)
    opens = sub["open"].to_numpy(float)
    closes = sub["close"].to_numpy(float)

    time_to_idx = {ts: idx for idx, ts in enumerate(raw_times)}

    raw_obs: list[SMCZone] = []
    ob_strong_map: dict[pd.Timestamp, bool] = {}
    break_kind: SwingKind = "high" if side == "buy" else "low"
    rel_swings = [s for s in all_swings if s.kind == break_kind]
    processed_sw: set[int] = set()
    sw_ptr = 0

    for b_idx in range(m):
        while sw_ptr < len(rel_swings) and rel_swings[sw_ptr].index + left <= b_idx:
            sw_ptr += 1
        if sw_ptr == 0:
            continue
        bsw = rel_swings[sw_ptr - 1]
        if bsw.index in processed_sw:
            continue
        cl = float(closes[b_idx])
        if not math.isfinite(cl) or (side == "buy" and cl <= bsw.price) or (side == "sell" and cl >= bsw.price):
            continue
        processed_sw.add(bsw.index)
        src_idx = None
        for j in range(b_idx - 1, bsw.index, -1):
            is_opp = (closes[j] < opens[j]) if side == "buy" else (closes[j] > opens[j])
            if is_opp:
                src_idx = j
                break
        if src_idx is None:
            continue
        src_lo = float(lows[src_idx])
        src_hi = float(highs[src_idx])
        if not (math.isfinite(src_lo) and math.isfinite(src_hi)):
            continue
        src_ts = raw_times[src_idx]
        raw_obs.append(
            SMCZone(
                lower=src_lo,
                upper=src_hi,
                side=side,
                kind="order_block",
                formed_at=src_ts,
                confirmed_at=raw_times[b_idx],
            )
        )
        local_atr = (
            float(atr_series[b_idx])
            if b_idx < len(atr_series) and math.isfinite(float(atr_series[b_idx])) and float(atr_series[b_idx]) > 0
            else fallback_atr
        )
        max_body_atr = 0.0
        for k in range(src_idx + 1, b_idx + 1):
            b_ratio = abs(closes[k] - opens[k]) / local_atr
            if b_ratio > max_body_atr:
                max_body_atr = b_ratio
        has_leg_fvg = False
        for k in range(max(0, src_idx), min(m - 2, b_idx)):
            if side == "buy" and lows[k + 2] > highs[k] + 0.10 * local_atr:
                has_leg_fvg = True
                break
            if side == "sell" and highs[k + 2] < lows[k] - 0.10 * local_atr:
                has_leg_fvg = True
                break
        ob_strong_map[src_ts] = bool(has_leg_fvg or max_body_atr >= 1.05)

    if composite_poi:
        candidate_zones: list[SMCZone] = list(raw_obs) + find_breaker_blocks(sub, side, left=left)
        if not is_counter_local:
            atr_pd = pd.Series(atr_series, index=sub.index) if m >= 14 else None
            candidate_zones.extend(find_inversion_fvgs(sub, side))
            candidate_zones.extend(find_displacement_fvgs(sub, side, fvgs=raw_fvgs, atr_series=atr_pd))
    else:
        candidate_zones = raw_obs + raw_fvgs

    out: list[EnrichedPOI] = []
    for z in candidate_zones:
        f_ts = pd.Timestamp(z.formed_at)
        c_ts = pd.Timestamp(z.effective_confirmed_at)
        z_idx = time_to_idx.get(c_ts, -1)
        if z_idx < 0 or z_idx >= m - 1:
            continue

        broken = False
        for k in range(z_idx + 1, m):
            if (side == "buy" and closes[k] < z.lower) or (side == "sell" and closes[k] > z.upper):
                broken = True
                break
        if broken:
            continue

        is_strong = ob_strong_map.get(f_ts, False) if z.kind == "order_block" else True
        if strong_ob_only and z.kind == "order_block" and not is_strong:
            continue

        leave_idx = z_idx + 1
        while leave_idx < m:
            if side == "buy" and lows[leave_idx] > z.upper:
                break
            if side == "sell" and highs[leave_idx] < z.lower:
                break
            leave_idx += 1

        touches = 0
        in_touch = False
        deep_mit = False
        mid_px = 0.5 * (z.lower + z.upper)
        for k in range(leave_idx, m - 1):
            touching_k = (lows[k] <= z.upper) and (highs[k] >= z.lower)
            if touching_k:
                if not in_touch:
                    touches += 1
                    in_touch = True
                if (side == "buy" and lows[k] <= mid_px) or (side == "sell" and highs[k] >= mid_px):
                    deep_mit = True
            else:
                in_touch = False

        if touches > max_prior_touches:
            continue
        if reject_deep_mitigated and deep_mit:
            continue

        local_a = (
            float(atr_series[z_idx])
            if z_idx < len(atr_series) and math.isfinite(float(atr_series[z_idx])) and float(atr_series[z_idx]) > 0
            else fallback_atr
        )
        w_atr = (z.upper - z.lower) / local_a

        entry_edge = z.upper if side == "buy" else z.lower
        dr_pos = (entry_edge - dr_lo) / dr_span
        if is_counter_local:
            if side == "buy" and dr_pos > discount_pullback_cap:
                continue
            if side == "sell" and dr_pos < (1.0 - discount_pullback_cap):
                continue

        overlap = False
        other_list = raw_fvgs if z.kind == "order_block" else raw_obs
        for oz in other_list:
            if min(z.upper, oz.upper) >= max(z.lower, oz.lower) - 0.15 * local_a:
                overlap = True
                break

        out.append(
            EnrichedPOI(
                zone=z,
                width_atr=w_atr,
                has_imbalance_or_disp=is_strong,
                has_ob_fvg_overlap=overlap,
                dr_pos=dr_pos,
                prior_touches=touches,
                deep_mitigated=deep_mit,
            )
        )

    return out


def has_mss_displacement(
    frame: pd.DataFrame,
    side: Bias,
    displacement_atr: float = 0.5,
    swing_window: int = 1,
) -> bool:
    if len(frame) < 2 or displacement_atr < 0:
        return False

    last_index = len(frame) - 1
    last = frame.iloc[last_index]
    relevant_kind: SwingKind = "high" if side == "buy" else "low"
    swings = [
        swing
        for swing in confirmed_swings(
            frame.iloc[: last_index + 1], left=swing_window, right=swing_window
        )
        if swing.kind == relevant_kind and swing.index < last_index
    ]
    if not swings:
        return False

    close = float(last["close"])
    broken_swing = swings[-1]
    if (side == "buy" and close <= broken_swing.price) or (
        side == "sell" and close >= broken_swing.price
    ):
        return False

    current_atr = float(atr(frame, period=14).iloc[last_index])
    open_price = float(last["open"])
    direction_matches = (
        close > open_price if side == "buy" else close < open_price
    )
    if not direction_matches:
        return False
    body = abs(close - open_price)
    return math.isfinite(current_atr) and current_atr > 0 and body + 1e-9 >= displacement_atr * current_atr


@dataclass(frozen=True)
class LiquidityPool:
    kind: str
    price: float
    side: Bias
    formed_at: pd.Timestamp | None = None
    touch_count: int = 1
    tolerance: float = 0.0
    priority: int = 1
    tier: Literal["major", "internal", "micro"] = "major"
    name: str = ""
    score: float = 0.0
    confluence_tags: tuple[str, ...] = ()
    source_tf: str = ""


@dataclass(frozen=True)
class SFPSweepResult:
    is_sweep: bool
    side: Bias
    swept_swing: SMCSwing | None
    sweep_price: float
    rejection_wick: float
    body: float
    atr_val: float
    target_swing: SMCSwing | None = None
    liquidity_pool: LiquidityPool | None = None


def find_liquidity_pools(
    frame_trigger: pd.DataFrame,
    setup_frame: pd.DataFrame | None = None,
    macro_frame: pd.DataFrame | None = None,
    swing_left: int = 2,
    eqh_tolerance_atr: float = 0.12,
    min_pool_distance_bars: int = 3,
    allowed_tiers: tuple[str, ...] = ("major", "internal", "micro"),
    external_pools: list[LiquidityPool] | None = None,
) -> list[LiquidityPool]:
    pools: list[LiquidityPool] = []
    if len(frame_trigger) < 10:
        return pools

    atr_series = atr(frame_trigger, 14)
    c_atr = float(atr_series.iloc[-1]) if not atr_series.empty and pd.notna(atr_series.iloc[-1]) else 1.0
    if c_atr <= 0:
        c_atr = 1.0

    atr_setup = c_atr * 2.0
    if setup_frame is not None and len(setup_frame) >= 14:
        s_atr = atr(setup_frame, 14)
        if not s_atr.empty and pd.notna(s_atr.iloc[-1]) and float(s_atr.iloc[-1]) > 0:
            atr_setup = float(s_atr.iloc[-1])

    atr_macro = atr_setup * 2.0
    if macro_frame is not None and len(macro_frame) >= 14:
        m_atr = atr(macro_frame, 14)
        if not m_atr.empty and pd.notna(m_atr.iloc[-1]) and float(m_atr.iloc[-1]) > 0:
            atr_macro = float(m_atr.iloc[-1])

    last_index = len(frame_trigger) - 1
    prior_bars = frame_trigger.iloc[:last_index]
    has_dt = "datetime" in frame_trigger.columns and not prior_bars.empty
    p_times = pd.to_datetime(prior_bars["datetime"], utc=True) if has_dt else pd.Series(dtype="datetime64[ns, UTC]")
    p_times_ns = p_times.dt.as_unit("ns").astype("int64").to_numpy() if has_dt else np.empty(0, dtype=np.int64)
    p_times_sorted = bool(len(p_times_ns) <= 1 or (p_times_ns[:-1] <= p_times_ns[1:]).all())
    p_times_list = p_times.tolist() if has_dt else []
    p_closes = prior_bars["close"].to_numpy(float) if not prior_bars.empty else None
    p_highs = prior_bars["high"].to_numpy(float) if not prior_bars.empty else np.empty(0, dtype=float)
    p_lows = prior_bars["low"].to_numpy(float) if not prior_bars.empty else np.empty(0, dtype=float)
    cur_dt = pd.to_datetime(frame_trigger["datetime"].iloc[last_index], utc=True) if "datetime" in frame_trigger.columns else None

    def _is_intact_since(price: float, side: Bias, since_dt: pd.Timestamp | None, tol_val: float = 0.0) -> bool:
        if p_closes is None or len(p_closes) == 0:
            return True
        if since_dt is not None and has_dt:
            ts_utc = pd.Timestamp(since_dt)
            if ts_utc.tzinfo is None:
                ts_utc = ts_utc.tz_localize("UTC")
            else:
                ts_utc = ts_utc.tz_convert("UTC")
            ts_ns = int(ts_utc.as_unit("ns").value)
            if p_times_sorted:
                idx_after = int(np.searchsorted(p_times_ns, ts_ns, side="right"))
                if idx_after >= len(p_closes):
                    return True
                sub_c = p_closes[idx_after:]
            else:
                sub_c = p_closes[p_times_ns > ts_ns]
                if len(sub_c) == 0:
                    return True
        else:
            sub_c = p_closes
        if side == "sell":
            return not bool((sub_c > price + tol_val).any())
        return not bool((sub_c < price - tol_val).any())

    if external_pools:
        for ep in external_pools:
            ep_px = float(ep.price)
            if not math.isfinite(ep_px) or ep_px <= 0.0:
                continue
            if _is_intact_since(ep_px, ep.side, ep.formed_at):
                pools.append(
                    LiquidityPool(
                        kind=ep.kind,
                        price=ep_px,
                        side=ep.side,
                        formed_at=ep.formed_at,
                        touch_count=max(1, int(ep.touch_count)),
                        tolerance=0.0,
                        priority=1,
                        tier="major",
                        name=ep.name or f"HTF {ep.kind.upper()} ({ep_px:.2f})",
                        score=float(ep.score) if ep.score > 0 else 3.2,
                        confluence_tags=ep.confluence_tags or (f"ext:{ep.kind}",),
                        source_tf=ep.source_tf or "1d",
                    )
                )

    recent_trigger = prior_bars.tail(120).reset_index(drop=True) if len(prior_bars) > 120 else prior_bars.reset_index(drop=True)
    recent_setup = (
        setup_frame.tail(120).reset_index(drop=True)
        if (setup_frame is not None and not setup_frame.empty)
        else None
    )
    recent_macro = (
        macro_frame.tail(80).reset_index(drop=True)
        if (macro_frame is not None and not macro_frame.empty)
        else None
    )

    single_frame_mode = (setup_frame is None and macro_frame is None)
    eq_sources: list[tuple[str, pd.DataFrame, float]] = []
    if recent_macro is not None and len(recent_macro) >= 8:
        eq_sources.append(("macro", recent_macro, eqh_tolerance_atr * atr_macro))
    if recent_setup is not None and len(recent_setup) >= 8:
        eq_sources.append(("setup", recent_setup, eqh_tolerance_atr * atr_setup))
    if len(recent_trigger) >= 8:
        eq_sources.append(("trigger", recent_trigger, eqh_tolerance_atr * c_atr))

    for source_name, f, tol_f in eq_sources:
        swings = confirmed_swings(f, left=swing_left, right=swing_left)
        f_has_dt = "datetime" in f.columns
        f_dts = f["datetime"].tolist() if f_has_dt else []
        f_closes = f["close"].to_numpy(dtype=float) if not f_has_dt else np.empty(0, dtype=float)
        is_major_eq = (source_name in ("macro", "setup") or single_frame_mode)
        pool_tier: Literal["major", "internal", "micro"] = "major" if is_major_eq else "micro"
        base_sc = 3.2 if is_major_eq else 2.8
        prefix = "Macro" if source_name == "macro" else ("Major" if is_major_eq else "Micro")

        for skind, side, pkind in (("high", "sell", "eqh"), ("low", "buy", "eql")):
            pts = [s for s in swings if s.kind == skind]
            for i in range(len(pts)):
                cluster = [pts[i]]
                for j in range(i + 1, len(pts)):
                    if pts[j].index - pts[i].index >= min_pool_distance_bars and abs(pts[j].price - pts[i].price) <= tol_f:
                        cluster.append(pts[j])
                if len(cluster) < 2:
                    continue
                eq_price = max(x.price for x in cluster) if side == "sell" else min(x.price for x in cluster)
                if f_has_dt:
                    s1_dt = pd.Timestamp(f_dts[cluster[0].index])
                    dt_val = pd.Timestamp(f_dts[cluster[-1].index])
                    if not _is_intact_since(eq_price, side, s1_dt, tol_f):
                        continue
                else:
                    dt_val = None
                    sub_after_c = f_closes[cluster[0].index + 1 :]
                    if len(sub_after_c) > 0:
                        if side == "sell" and bool((sub_after_c > eq_price + tol_f).any()):
                            continue
                        if side == "buy" and bool((sub_after_c < eq_price - tol_f).any()):
                            continue
                touches = len(cluster)
                sc = base_sc + (0.3 if touches >= 3 else 0.0)
                tags = (f"{pkind}_{source_name}", *(("multi_touch",) if touches >= 3 else ()))
                pools.append(
                    LiquidityPool(
                        kind=pkind,
                        price=eq_price,
                        side=side,
                        formed_at=dt_val,
                        touch_count=touches,
                        tolerance=tol_f,
                        priority=1,
                        tier=pool_tier,
                        name=f"{prefix} {pkind.upper()} x{touches} ({eq_price:.2f})",
                        score=sc,
                        confluence_tags=tags,
                        source_tf=source_name,
                    )
                )

    if cur_dt is not None and has_dt:
        htf_for_week = macro_frame if (macro_frame is not None and len(macro_frame) >= 30) else setup_frame
        if htf_for_week is not None and not htf_for_week.empty and "datetime" in htf_for_week.columns:
            try:
                dt_w = pd.to_datetime(htf_for_week["datetime"], utc=True)
                iso_cur = cur_dt.isocalendar()
                cur_yw = int(iso_cur.year) * 100 + int(iso_cur.week)
                iso_df = dt_w.dt.isocalendar()
                yw_arr = iso_df["year"].to_numpy(int) * 100 + iso_df["week"].to_numpy(int)
                prev_mask_w = yw_arr < cur_yw
                if prev_mask_w.any():
                    pw = int(yw_arr[prev_mask_w].max())
                    pw_bars = htf_for_week.iloc[yw_arr == pw]
                    if len(pw_bars) >= 5:
                        pwh = float(pw_bars["high"].max())
                        pwl = float(pw_bars["low"].min())
                        pw_end = pd.Timestamp(pw_bars["datetime"].iloc[-1])
                        if _is_intact_since(pwh, "sell", pw_end):
                            pools.append(LiquidityPool(
                                kind="pwh", price=pwh, side="sell", formed_at=pw_end,
                                priority=1, tier="major", name=f"PWH ({pwh:.2f})",
                                score=3.2, confluence_tags=("pwh",), source_tf="1w",
                            ))
                        if _is_intact_since(pwl, "buy", pw_end):
                            pools.append(LiquidityPool(
                                kind="pwl", price=pwl, side="buy", formed_at=pw_end,
                                priority=1, tier="major", name=f"PWL ({pwl:.2f})",
                                score=3.2, confluence_tags=("pwl",), source_tf="1w",
                            ))
            except Exception:
                pass

        if len(prior_bars) >= 16:
            try:
                day_ns = 86_400_000_000_000
                hr_ns = 3_600_000_000_000
                curr_day_id = int(cur_dt.as_unit("ns").value) // day_ns
                p_day_ids = p_times_ns // day_ns
                p_hours = (p_times_ns % day_ns) // hr_ns
                u_days, u_cnts = np.unique(p_day_ids, return_counts=True)
                valid_prev_days = u_days[(u_days < curr_day_id) & (u_cnts >= 8)]
                if len(valid_prev_days) > 0:
                    prev_day_id = int(valid_prev_days[-1])
                    prev_idx = np.flatnonzero(p_day_ids == prev_day_id)
                    pdh = float(p_highs[prev_idx].max())
                    pdl = float(p_lows[prev_idx].min())
                    pd_end = pd.Timestamp(p_times_list[int(prev_idx[-1])])
                    if _is_intact_since(pdh, "sell", pd_end):
                        pools.append(LiquidityPool(
                            kind="pdh", price=pdh, side="sell", formed_at=pd_end,
                            priority=1, tier="major", name=f"PDH ({pdh:.2f})",
                            score=3.0, confluence_tags=("pdh",), source_tf="1d",
                        ))
                    if _is_intact_since(pdl, "buy", pd_end):
                        pools.append(LiquidityPool(
                            kind="pdl", price=pdl, side="buy", formed_at=pd_end,
                            priority=1, tier="major", name=f"PDL ({pdl:.2f})",
                            score=3.0, confluence_tags=("pdl",), source_tf="1d",
                        ))

                    prev_hrs = p_hours[prev_idx]
                    ny_idx = prev_idx[(prev_hrs >= 12) & (prev_hrs < 21)]
                    if len(ny_idx) >= 6:
                        nyh = float(p_highs[ny_idx].max())
                        nyl = float(p_lows[ny_idx].min())
                        ny_end = pd.Timestamp(p_times_list[int(ny_idx[-1])])
                        if _is_intact_since(nyh, "sell", ny_end):
                            pools.append(LiquidityPool(
                                kind="ny_high", price=nyh, side="sell", formed_at=ny_end,
                                priority=1, tier="major", name=f"NY High ({nyh:.2f})",
                                score=3.0, confluence_tags=("ny_session",), source_tf="session",
                            ))
                        if _is_intact_since(nyl, "buy", ny_end):
                            pools.append(LiquidityPool(
                                kind="ny_low", price=nyl, side="buy", formed_at=ny_end,
                                priority=1, tier="major", name=f"NY Low ({nyl:.2f})",
                                score=3.0, confluence_tags=("ny_session",), source_tf="session",
                            ))

                today_idx = np.flatnonzero(p_day_ids == curr_day_id)
                if len(today_idx) > 0:
                    today_hrs = p_hours[today_idx]
                    if cur_dt.hour >= 7:
                        asia_idx = today_idx[today_hrs < 7]
                        if len(asia_idx) >= 6:
                            a_high = float(p_highs[asia_idx].max())
                            a_low = float(p_lows[asia_idx].min())
                            a_end = pd.Timestamp(p_times_list[int(asia_idx[-1])])
                            if _is_intact_since(a_high, "sell", a_end):
                                pools.append(LiquidityPool(
                                    kind="session_high", price=a_high, side="sell", formed_at=a_end,
                                    priority=1, tier="major", name=f"Asian High ({a_high:.2f})",
                                    score=2.5, confluence_tags=("asian_session",), source_tf="session",
                                ))
                            if _is_intact_since(a_low, "buy", a_end):
                                pools.append(LiquidityPool(
                                    kind="session_low", price=a_low, side="buy", formed_at=a_end,
                                    priority=1, tier="major", name=f"Asian Low ({a_low:.2f})",
                                    score=2.5, confluence_tags=("asian_session",), source_tf="session",
                                ))
                    if cur_dt.hour >= 12:
                        lon_idx = today_idx[(today_hrs >= 7) & (today_hrs < 12)]
                        if len(lon_idx) >= 6:
                            l_high = float(p_highs[lon_idx].max())
                            l_low = float(p_lows[lon_idx].min())
                            l_end = pd.Timestamp(p_times_list[int(lon_idx[-1])])
                            if _is_intact_since(l_high, "sell", l_end):
                                pools.append(LiquidityPool(
                                    kind="london_high", price=l_high, side="sell", formed_at=l_end,
                                    priority=1, tier="major", name=f"London High ({l_high:.2f})",
                                    score=2.6, confluence_tags=("london_session",), source_tf="session",
                                ))
                            if _is_intact_since(l_low, "buy", l_end):
                                pools.append(LiquidityPool(
                                    kind="london_low", price=l_low, side="buy", formed_at=l_end,
                                    priority=1, tier="major", name=f"London Low ({l_low:.2f})",
                                    score=2.6, confluence_tags=("london_session",), source_tf="session",
                                ))
            except Exception:
                pass

    for src_tag, htf_frame, base_sc, prio, k_prefix in (
        ("macro", recent_macro, 2.5, 1, "macro"),
        ("setup", recent_setup, 2.0, 2, "major"),
    ):
        if htf_frame is not None and not htf_frame.empty and len(htf_frame) >= 5:
            htf_swings = confirmed_swings(htf_frame, left=swing_left, right=swing_left)
            htf_has_dt = "datetime" in htf_frame.columns
            htf_dts = htf_frame["datetime"].tolist() if htf_has_dt else []
            for s in htf_swings:
                dt_val = pd.Timestamp(htf_dts[s.index]) if htf_has_dt else None
                side_s: Bias = "sell" if s.kind == "high" else "buy"
                if not _is_intact_since(s.price, side_s, dt_val):
                    continue
                label_prefix = "Macro" if src_tag == "macro" else "HTF"
                pools.append(
                    LiquidityPool(
                        kind=f"{k_prefix}_{s.kind}",
                        price=s.price,
                        side=side_s,
                        formed_at=dt_val,
                        touch_count=1,
                        priority=prio,
                        tier="major",
                        name=f"{label_prefix} Swing {'High' if s.kind == 'high' else 'Low'} ({s.price:.2f})",
                        score=base_sc,
                        confluence_tags=(f"{src_tag}_swing",),
                        source_tf=src_tag,
                    )
                )

    trig_swings = confirmed_swings(recent_trigger, left=swing_left, right=swing_left)
    trig_has_dt = "datetime" in recent_trigger.columns
    trig_dts = recent_trigger["datetime"].tolist() if trig_has_dt else []
    trig_closes = recent_trigger["close"].to_numpy(dtype=float)
    for s in trig_swings:
        dt_val = pd.Timestamp(trig_dts[s.index]) if trig_has_dt else None
        bars_after_c = trig_closes[s.index + 1 :]
        if len(bars_after_c) > 0:
            if s.kind == "high" and bool((bars_after_c > s.price).any()):
                continue
            if s.kind == "low" and bool((bars_after_c < s.price).any()):
                continue
        pools.append(
            LiquidityPool(
                kind="minor_high" if s.kind == "high" else "minor_low",
                price=s.price,
                side="sell" if s.kind == "high" else "buy",
                formed_at=dt_val,
                touch_count=1,
                priority=3,
                tier="internal",
                name=f"Minor Swing {'High' if s.kind == 'high' else 'Low'} ({s.price:.2f})",
                score=0.5,
                confluence_tags=("internal_minor",),
                source_tf="trigger",
            )
        )

    deduped: list[LiquidityPool] = []
    seen_levels: set[tuple[str, float]] = set()
    for p in pools:
        if p.tier not in allowed_tiers:
            continue
        p_rounded = round(p.price, 2 if p.price > 10 else 5)
        key = (p.kind, p_rounded)
        if key not in seen_levels:
            seen_levels.add(key)
            deduped.append(p)

    cluster_radius = 0.25 * atr_setup
    enriched_pools: list[LiquidityPool] = []
    for p in deduped:
        if p.tier == "internal":
            enriched_pools.append(p)
            continue
        nearby_kinds = {
            q.kind for q in deduped
            if q.side == p.side and q.tier != "internal" and abs(q.price - p.price) <= cluster_radius
        }
        if len(nearby_kinds) >= 2:
            enriched_pools.append(
                LiquidityPool(
                    kind=p.kind,
                    price=p.price,
                    side=p.side,
                    formed_at=p.formed_at,
                    touch_count=p.touch_count,
                    tolerance=p.tolerance,
                    priority=p.priority,
                    tier=p.tier,
                    name=p.name,
                    score=round(p.score + 0.5, 2),
                    confluence_tags=(*p.confluence_tags, "clustered"),
                    source_tf=p.source_tf,
                )
            )
        else:
            enriched_pools.append(p)

    return enriched_pools


def check_sfp_sweep_trigger(
    frame: pd.DataFrame,
    swing_left: int = 2,
    max_penetration_atr: float = 1.0,
    min_wick_body_ratio: float = 1.5,
) -> SFPSweepResult:
    default_res = SFPSweepResult(
        is_sweep=False,
        side="buy",
        swept_swing=None,
        sweep_price=0.0,
        rejection_wick=0.0,
        body=0.0,
        atr_val=0.0,
    )
    if len(frame) < 15:
        return default_res

    last_index = len(frame) - 1
    last = frame.iloc[last_index]
    c_open = float(last["open"])
    c_high = float(last["high"])
    c_low = float(last["low"])
    c_close = float(last["close"])
    body = max(abs(c_close - c_open), 1e-9)

    atr_series = atr(frame, period=14)
    current_atr = float(atr_series.iloc[last_index]) if pd.notna(atr_series.iloc[last_index]) else 0.0
    if current_atr <= 0:
        return default_res

    swings = confirmed_swings(frame.iloc[:last_index], left=swing_left, right=swing_left)
    if not swings:
        return default_res

    high_swings = [s for s in swings if s.kind == "high"]
    low_swings = [s for s in swings if s.kind == "low"]

    if high_swings:
        target_high = high_swings[-1]
        penetration = c_high - target_high.price
        if penetration > 0 and c_close < target_high.price:
            upper_wick = c_high - max(c_open, c_close)
            if penetration <= max_penetration_atr * current_atr and upper_wick >= min_wick_body_ratio * body:
                return SFPSweepResult(
                    is_sweep=True,
                    side="sell",
                    swept_swing=target_high,
                    sweep_price=c_high,
                    rejection_wick=upper_wick,
                    body=body,
                    atr_val=current_atr,
                )

    if low_swings:
        target_low = low_swings[-1]
        penetration = target_low.price - c_low
        if penetration > 0 and c_close > target_low.price:
            lower_wick = min(c_open, c_close) - c_low
            if penetration <= max_penetration_atr * current_atr and lower_wick >= min_wick_body_ratio * body:
                return SFPSweepResult(
                    is_sweep=True,
                    side="buy",
                    swept_swing=target_low,
                    sweep_price=c_low,
                    rejection_wick=lower_wick,
                    body=body,
                    atr_val=current_atr,
                )

    return default_res


def _select_opposing_pool_target(
    active_pools: list[LiquidityPool],
    bias: Bias,
    close_price: float,
    est_sl_dist: float,
) -> SMCSwing | None:
    kind_target: SwingKind = "high" if bias == "buy" else "low"
    if bias == "buy":
        opp = [p for p in active_pools if p.side == "sell" and p.price > close_price]
    else:
        opp = [p for p in active_pools if p.side == "buy" and p.price < close_price]
    if not opp:
        return None

    in_sweet_spot = [
        p for p in opp
        if 1.5 * est_sl_dist <= abs(p.price - close_price) <= 2.5 * est_sl_dist
    ]
    if in_sweet_spot:
        best = min(in_sweet_spot, key=lambda p: (abs(p.price - close_price), p.priority))
        return SMCSwing(index=0, price=best.price, kind=kind_target)

    major_beyond = [
        p for p in opp
        if p.tier == "major" and abs(p.price - close_price) >= 1.5 * est_sl_dist
    ]
    if major_beyond:
        best = min(major_beyond, key=lambda p: abs(p.price - close_price))
        return SMCSwing(index=0, price=best.price, kind=kind_target)

    best_any = min(opp, key=lambda p: (p.priority, abs(p.price - close_price)))
    return SMCSwing(index=0, price=best_any.price, kind=kind_target)


def find_standalone_sfp_sweep(
    frame_trigger: pd.DataFrame,
    bias: Bias,
    setup_frame: pd.DataFrame | None = None,
    macro_frame: pd.DataFrame | None = None,
    swing_left: int = 2,
    max_penetration_atr: float = 1.0,
    min_wick_body_ratio: float = 1.5,
    eqh_tolerance_atr: float = 0.12,
    allowed_tiers: tuple[str, ...] = ("major", "internal", "micro"),
    require_post_confirmation: bool = False,
    min_pool_score: float = 2.5,
    external_pools: list[LiquidityPool] | None = None,
    min_penetration_atr: float = MIN_SWEEP_PENETRATION_ATR,
    allow_counter_setup: bool = True,
) -> SFPSweepResult:
    default_res = SFPSweepResult(
        is_sweep=False,
        side=bias,
        swept_swing=None,
        sweep_price=0.0,
        rejection_wick=0.0,
        body=0.0,
        atr_val=0.0,
    )
    if len(frame_trigger) < 15:
        return default_res

    last_index = len(frame_trigger) - 1
    last = frame_trigger.iloc[last_index]
    c_open = float(last["open"])
    c_high = float(last["high"])
    c_low = float(last["low"])
    c_close = float(last["close"])
    body = max(abs(c_close - c_open), 1e-9)
    candle_range = max(c_high - c_low, 1e-9)

    atr_series = atr(frame_trigger, period=14)
    current_atr = float(atr_series.iloc[last_index]) if pd.notna(atr_series.iloc[last_index]) else 0.0
    if current_atr <= 0:
        return default_res

    prior_bars = frame_trigger.iloc[:last_index]
    is_multi_tf = (setup_frame is not None) or (macro_frame is not None)

    active_pools = find_liquidity_pools(
        frame_trigger=frame_trigger,
        setup_frame=setup_frame,
        macro_frame=macro_frame,
        swing_left=swing_left,
        eqh_tolerance_atr=eqh_tolerance_atr,
        allowed_tiers=allowed_tiers,
        external_pools=external_pools,
    )

    ctx_bonus = 0.0
    ctx_tags: list[str] = []
    is_counter_setup = False
    dir_ok = (c_close > c_open) if bias == "buy" else (c_close < c_open)
    if is_multi_tf:
        if setup_frame is not None and len(setup_frame) >= 8:
            s_bias = determine_structure_bias(setup_frame.tail(60).reset_index(drop=True), left=swing_left)
            if s_bias == bias:
                ctx_bonus += 1.0
                ctx_tags.append("1h_aligned")
            elif s_bias is not None and s_bias != bias:
                ctx_bonus -= 1.0
                ctx_tags.append("1h_counter")
                is_counter_setup = True

        if dir_ok:
            ctx_bonus += 0.5
            ctx_tags.append("dir_body")

        ref_dr = macro_frame if (macro_frame is not None and len(macro_frame) >= 10) else setup_frame
        if ref_dr is not None and not ref_dr.empty:
            dr_sub = ref_dr.tail(30)
            dr_eq = float((dr_sub["high"].max() + dr_sub["low"].min()) / 2.0)
            in_pd = (c_close <= dr_eq) if bias == "buy" else (c_close >= dr_eq)
            if in_pd:
                ctx_bonus += 0.3
                ctx_tags.append("ote_pd")

    candle_mid = (c_high + c_low) / 2.0
    sweep_extreme = c_low if bias == "buy" else c_high
    est_sl_dist = max(abs(c_close - sweep_extreme) + 0.45 * current_atr, 0.8 * current_atr)
    nearest_target = _select_opposing_pool_target(active_pools, bias, c_close, est_sl_dist)

    entry_pools = [
        p for p in active_pools
        if p.side == bias and (p.tier == "major" or not is_multi_tf)
    ]

    min_pen_abs = (
        max(min_penetration_atr * current_atr, 1e-12)
        if (is_multi_tf and min_penetration_atr > 0)
        else 1e-12
    )
    max_pen_abs = max_penetration_atr * current_atr

    valid_pool_sweeps: list[tuple[LiquidityPool, float, float]] = []
    for p in entry_pools:
        if p.tier == "internal" or (is_multi_tf and p.tier != "major"):
            continue
        if is_multi_tf and is_counter_setup:
            if not allow_counter_setup:
                continue
            if not dir_ok:
                continue
        is_ext_pool = any(str(t).startswith("ext:") for t in p.confluence_tags)
        base_p_score = (
            min(p.score, MAX_COUNTER_EXT_POOL_SCORE)
            if (is_multi_tf and is_counter_setup and is_ext_pool)
            else p.score
        )
        eff_score = round(base_p_score + ctx_bonus, 2)
        if is_multi_tf and eff_score < min_pool_score:
            continue
        if bias == "buy":
            if not (c_low < p.price < c_close):
                continue
            penetration = p.price - c_low
            rej_wick = min(c_open, c_close) - c_low
        else:
            if not (c_high > p.price > c_close):
                continue
            penetration = c_high - p.price
            rej_wick = c_high - max(c_open, c_close)

        if min_pen_abs <= penetration <= max_pen_abs:
            wick_ratio = rej_wick / body
            wick_to_range = rej_wick / candle_range
            if wick_ratio >= min_wick_body_ratio or wick_to_range >= 0.35:
                scored_pool = LiquidityPool(
                    kind=p.kind,
                    price=p.price,
                    side=p.side,
                    formed_at=p.formed_at,
                    touch_count=p.touch_count,
                    tolerance=p.tolerance,
                    priority=p.priority,
                    tier=p.tier,
                    name=p.name,
                    score=eff_score,
                    confluence_tags=(*p.confluence_tags, *ctx_tags),
                    source_tf=p.source_tf,
                )
                valid_pool_sweeps.append((scored_pool, penetration, rej_wick))

    if valid_pool_sweeps:
        best_pool, _, best_wick = max(
            valid_pool_sweeps, key=lambda x: (x[0].score, -x[0].priority, x[2])
        )
        sim_kind: SwingKind = "low" if bias == "buy" else "high"
        simulated_swing = SMCSwing(index=0, price=best_pool.price, kind=sim_kind)
        return SFPSweepResult(
            is_sweep=True,
            side=bias,
            swept_swing=simulated_swing,
            sweep_price=sweep_extreme,
            rejection_wick=best_wick,
            body=body,
            atr_val=current_atr,
            target_swing=nearest_target or simulated_swing,
            liquidity_pool=best_pool,
        )

    if is_multi_tf:
        watch_pools = [p for p in active_pools if p.side == bias and p.tier == "major"]
        watch_pool = min(watch_pools, key=lambda p: abs(p.price - c_close)) if watch_pools else None
        watch_swing = (
            SMCSwing(index=0, price=watch_pool.price, kind=("low" if bias == "buy" else "high"))
            if watch_pool is not None
            else nearest_target
        )
        return SFPSweepResult(
            is_sweep=False,
            side=bias,
            swept_swing=None,
            sweep_price=0.0,
            rejection_wick=0.0,
            body=body,
            atr_val=current_atr,
            target_swing=watch_swing,
            liquidity_pool=watch_pool,
        )

    trig_swings = confirmed_swings(prior_bars, left=swing_left, right=swing_left)
    if bias == "buy":
        intact_lows = [
            s for s in trig_swings
            if s.kind == "low" and (prior_bars.iloc[s.index + 1 :].empty or not (prior_bars.iloc[s.index + 1 :]["close"] < s.price).any())
        ]
        if c_close < c_open and c_close < candle_mid:
            return default_res
        valid_sweeps = [
            (s, s.price - c_low, min(c_open, c_close) - c_low)
            for s in intact_lows
            if c_low < s.price < c_close
            and 0 < (s.price - c_low) <= max_penetration_atr * current_atr
            and (((min(c_open, c_close) - c_low) / body >= min_wick_body_ratio) or ((min(c_open, c_close) - c_low) / candle_range >= 0.35))
        ]
        if valid_sweeps:
            best_swing, _, best_wick = max(valid_sweeps, key=lambda x: (x[0].price, x[2]))
            return SFPSweepResult(
                is_sweep=True,
                side="buy",
                swept_swing=best_swing,
                sweep_price=c_low,
                rejection_wick=best_wick,
                body=body,
                atr_val=current_atr,
                target_swing=nearest_target or best_swing,
            )
    else:
        intact_highs = [
            s for s in trig_swings
            if s.kind == "high" and (prior_bars.iloc[s.index + 1 :].empty or not (prior_bars.iloc[s.index + 1 :]["close"] > s.price).any())
        ]
        if c_close > c_open and c_close > candle_mid:
            return default_res
        valid_sweeps_s = [
            (s, c_high - s.price, c_high - max(c_open, c_close))
            for s in intact_highs
            if c_high > s.price > c_close
            and 0 < (c_high - s.price) <= max_penetration_atr * current_atr
            and (((c_high - max(c_open, c_close)) / body >= min_wick_body_ratio) or ((c_high - max(c_open, c_close)) / candle_range >= 0.35))
        ]
        if valid_sweeps_s:
            best_swing, _, best_wick = max(valid_sweeps_s, key=lambda x: (-x[0].price, x[2]))
            return SFPSweepResult(
                is_sweep=True,
                side="sell",
                swept_swing=best_swing,
                sweep_price=c_high,
                rejection_wick=best_wick,
                body=body,
                atr_val=current_atr,
                target_swing=nearest_target or best_swing,
            )

    return default_res


def _safe_fallback_atr(highs: np.ndarray, lows: np.ndarray) -> float:
    diffs = np.asarray(highs, dtype=float) - np.asarray(lows, dtype=float)
    fin = diffs[np.isfinite(diffs)]
    if fin.size == 0:
        return 1e-9
    mean_v = float(np.mean(fin))
    return mean_v if (math.isfinite(mean_v) and mean_v > 1e-9) else 1e-9


def is_in_dead_rollover(
    hour_utc: int,
    minute_utc: int,
    *,
    start_hour_utc: int | None = None,
    end_hour_utc: int | None = None,
    end_minute_utc: int | None = None,
) -> bool:
    from .configs import (
        DEAD_ROLLOVER_END_HOUR_UTC,
        DEAD_ROLLOVER_END_MINUTE_UTC,
        DEAD_ROLLOVER_START_HOUR_UTC,
    )

    st = int(DEAD_ROLLOVER_START_HOUR_UTC if start_hour_utc is None else start_hour_utc) % 24
    en = int(DEAD_ROLLOVER_END_HOUR_UTC if end_hour_utc is None else end_hour_utc) % 24
    en_m = int(DEAD_ROLLOVER_END_MINUTE_UTC if end_minute_utc is None else end_minute_utc)
    hr = int(hour_utc) % 24
    mn = int(minute_utc)
    if st > en:
        return hr >= st or hr < en or (hr == en and mn < en_m)
    if st < en:
        return (st <= hr < en) or (hr == en and mn < en_m)
    return hr == st and mn < en_m


def check_smart_antitrap_shield(
    symbol: str,
    side: str,
    flow: str,
    frame_trigger: pd.DataFrame,
    *,
    atr_val: float | None = None,
    confirm_time: pd.Timestamp | None = None,
    has_mss: bool = False,
    active_zone: SMCZone | None = None,
    setup_frame: pd.DataFrame | None = None,
    planned_stop: float | None = None,
    swing_left: int = 2,
    intact_obs: list[SMCZone] | None = None,
    setup_atr: float | None = None,
    enable_fvg_inducement_shield: bool | None = None,
    weekend_require_mss: bool | None = None,
) -> tuple[str | None, str | None]:
    from .configs import get_symbol_profile

    sym_u = str(symbol or "").strip().upper()
    side_l = str(side or "").strip().lower()
    flow_u = str(flow or "").strip().upper()
    sym_prof = get_symbol_profile(sym_u)

    if confirm_time is not None:
        ts = pd.Timestamp(confirm_time)
        if not pd.isna(ts):
            ts_utc = ts.tz_convert("UTC") if ts.tzinfo is not None else ts.tz_localize("UTC")
            hr_utc = int(ts_utc.hour)
            mn_utc = int(ts_utc.minute)
            wd = int(ts_utc.weekday())
            if is_in_dead_rollover(hr_utc, mn_utc):
                return (
                    "dead_rollover_session",
                    f"Khiên chống bẫy: Giờ giao phiên mỏng thanh khoản ({hr_utc:02d}:{mn_utc:02d} UTC / 04:00-07:30 VN).",
                )
            wknd_req_mss = (
                bool(weekend_require_mss)
                if weekend_require_mss is not None
                else (sym_prof.weekend_require_mss if sym_prof is not None else any(k in sym_u for k in ("BTC", "ETH")))
            )
            if wknd_req_mss and wd in (5, 6) and flow_u == "L1" and not has_mss:
                return (
                    "weekend_crypto_no_mss",
                    f"Khiên chống bẫy: {symbol} phiên cuối tuần Luồng 1 yêu cầu nến MSS phá cấu trúc (tránh râu đơn lẻ).",
                )

    if frame_trigger is None or len(frame_trigger) < 4:
        return None, None
    a = float(atr_val) if (atr_val is not None and math.isfinite(atr_val) and atr_val > 0) else 0.0
    if a <= 0:
        atr_s = atr(frame_trigger, 14)
        if not atr_s.empty and pd.notna(atr_s.iloc[-1]) and float(atr_s.iloc[-1]) > 0:
            a = float(atr_s.iloc[-1])
    if a <= 0:
        return None, None
    o_last = float(frame_trigger["open"].iloc[-1])
    c_last = float(frame_trigger["close"].iloc[-1])
    o_prev = float(frame_trigger["open"].iloc[-2])
    c_prev = float(frame_trigger["close"].iloc[-2])
    c_prev3 = float(frame_trigger["close"].iloc[-4])
    if not all(math.isfinite(v) for v in (o_last, c_last, o_prev, c_prev, c_prev3)):
        return None, None

    body_atr = abs(c_last - o_last) / a
    dir_ok = (c_last > o_last) if side_l == "buy" else (c_last < o_last)
    prev_counter_body = ((o_prev - c_prev) if side_l == "buy" else (c_prev - o_prev)) / a
    prev3_counter_move = ((c_prev3 - c_last) if side_l == "buy" else (c_last - c_prev3)) / a

    if (not dir_ok or body_atr < 0.08) and (prev_counter_body >= 0.65 or prev3_counter_move >= 1.20):
        return (
            "weak_doji_vs_impulse",
            f"Khiên chống bẫy: Nến kích hoạt mỏng/ngược màu (body={body_atr:.2f} ATR) đối đầu xung lực ngược chiều ({max(prev_counter_body, prev3_counter_move):.2f} ATR).",
        )

    check_fvg_inducement = (
        bool(enable_fvg_inducement_shield)
        if enable_fvg_inducement_shield is not None
        else (
            sym_prof.enable_fvg_inducement_shield
            if sym_prof is not None
            else ("XAU" not in sym_u and "GOLD" not in sym_u)
        )
    )
    if (
        check_fvg_inducement
        and flow_u == "L1"
        and active_zone is not None
        and active_zone.kind == "fvg"
        and planned_stop is not None
        and (not has_mss or body_atr < 0.12 or not dir_ok)
    ):
        obs = intact_obs
        s_sub = None
        if obs is None and setup_frame is not None and len(setup_frame) >= 10:
            s_sub = setup_frame.tail(60).reset_index(drop=True)
            obs = find_order_blocks(s_sub, side_l, left=swing_left)
        elif setup_frame is not None and not setup_frame.empty:
            s_sub = setup_frame

        if obs:
            s_a = float(setup_atr) if (setup_atr is not None and math.isfinite(setup_atr) and setup_atr > 0) else 0.0
            if s_a <= 0 and s_sub is not None and len(s_sub) >= 14:
                sa_series = atr(s_sub, 14)
                if not sa_series.empty and pd.notna(sa_series.iloc[-1]) and float(sa_series.iloc[-1]) > 0:
                    s_a = float(sa_series.iloc[-1])
            if s_a <= 0:
                s_a = a * 2.0

            if "datetime" not in frame_trigger.columns or pd.isna(frame_trigger["datetime"].iloc[-1]):
                return None, None
            planned_stop_f = float(planned_stop)
            if not math.isfinite(planned_stop_f):
                return None, None
            bar_raw = pd.Timestamp(frame_trigger["datetime"].iloc[-1])
            bar_utc = bar_raw.tz_convert("UTC") if bar_raw.tzinfo is not None else bar_raw.tz_localize("UTC")
            s_times = (
                pd.to_datetime(s_sub["datetime"], utc=True)
                if (s_sub is not None and "datetime" in s_sub.columns)
                else None
            )
            s_closes = s_sub["close"].to_numpy(float) if s_sub is not None else None

            for ob in obs:
                if ob.side != side_l:
                    continue
                ob_ts = pd.Timestamp(ob.formed_at)
                ob_utc = ob_ts.tz_convert("UTC") if ob_ts.tzinfo is not None else ob_ts.tz_localize("UTC")
                if ob_utc >= bar_utc:
                    continue
                if s_times is not None and s_closes is not None:
                    idx_after = int(s_times.searchsorted(ob_utc, side="right"))
                    after_c = s_closes[idx_after:]
                    if len(after_c) > 0:
                        if side_l == "sell" and (after_c > ob.upper).any():
                            continue
                        if side_l == "buy" and (after_c < ob.lower).any():
                            continue

                if side_l == "sell" and ob.upper > active_zone.upper and (ob.upper - active_zone.upper) <= 3.0 * s_a:
                    if float(planned_stop) <= ob.upper:
                        return (
                            "fvg_inducement_under_ob",
                            f"Khiên chống bẫy: FVG ({active_zone.upper:g}) nằm lọt dưới Order Block [{ob.lower:g}-{ob.upper:g}] (SL {planned_stop:g} nằm trong lòng OB) kèm nến yếu.",
                        )
                elif side_l == "buy" and ob.lower < active_zone.lower and (active_zone.lower - ob.lower) <= 3.0 * s_a:
                    if float(planned_stop) >= ob.lower:
                        return (
                            "fvg_inducement_under_ob",
                            f"Khiên chống bẫy: FVG ({active_zone.lower:g}) nằm lọt trên Order Block [{ob.lower:g}-{ob.upper:g}] (SL {planned_stop:g} nằm trong lòng OB) kèm nến yếu.",
                        )

    return None, None


TrendPhaseType = Literal[
    "ACCUMULATION_COMPRESSION",
    "INITIATION",
    "EXPANSION",
    "EXHAUSTION_DISTRIBUTION",
]

BoxStatusType = Literal["ACTIVE", "BROKEN_UP", "BROKEN_DOWN"]

_CONTEXT_TF_MINUTES: dict[str, float] = {
    "1min": 1.0,
    "1m": 1.0,
    "2min": 2.0,
    "2m": 2.0,
    "3min": 3.0,
    "3m": 3.0,
    "4min": 4.0,
    "4m": 4.0,
    "5min": 5.0,
    "5m": 5.0,
    "6min": 6.0,
    "6m": 6.0,
    "9min": 9.0,
    "9m": 9.0,
    "10min": 10.0,
    "10m": 10.0,
    "12min": 12.0,
    "12m": 12.0,
    "15min": 15.0,
    "15m": 15.0,
    "20min": 20.0,
    "20m": 20.0,
    "30min": 30.0,
    "30m": 30.0,
    "45min": 45.0,
    "45m": 45.0,
    "1h": 60.0,
    "2h": 120.0,
    "3h": 180.0,
    "4h": 240.0,
    "6h": 360.0,
    "8h": 480.0,
    "12h": 720.0,
    "1d": 1440.0,
    "1w": 10080.0,
    "1M": 43200.0,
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


def _context_tf_mins(tf: str) -> float:
    raw = str(tf or "").strip()
    if raw in _CONTEXT_TF_MINUTES:
        return _CONTEXT_TF_MINUTES[raw]
    low = raw.lower()
    if low in _CONTEXT_TF_MINUTES and raw != "1M":
        return _CONTEXT_TF_MINUTES[low]
    return 15.0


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
    if (
        not np.any(np.isfinite(closes))
        or not np.any(np.isfinite(highs))
        or not np.any(np.isfinite(lows))
    ):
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
    atr_arr = atr(sub, period=14).to_numpy(dtype=float)
    cur_atr = float(atr_arr[-1]) if len(atr_arr) and math.isfinite(atr_arr[-1]) and atr_arr[-1] > 0 else _safe_fallback_atr(highs, lows)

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
            if np.any(np.isfinite(seg_lows)):
                rel_min = int(np.nanargmin(seg_lows))
                origin_idx = seg_start + rel_min
                origin_price = float(lows[origin_idx])
        elif len(sl_list) >= 1:
            origin_idx = sl_list[-1].index
            origin_price = float(sl_list[-1].price)
            provisional = True
        else:
            origin_idx = int(np.nanargmin(lows))
            origin_price = float(lows[origin_idx])
            provisional = True
        if origin_price is not None and not math.isfinite(origin_price):
            origin_price = None
            origin_idx = None

        origin_swept = bool(
            origin_idx is not None
            and origin_price is not None
            and np.any(lows[origin_idx + 1 :] < origin_price)
            and np.all(closes[origin_idx + 1 :] >= origin_price)
        )
        last_close = float(closes[-1])
        dist_atr = (
            ((last_close - origin_price) / cur_atr)
            if (origin_price is not None and math.isfinite(last_close) and cur_atr > 0)
            else 0.0
        )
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
            if np.any(np.isfinite(seg_highs)):
                rel_max = int(np.nanargmax(seg_highs))
                origin_idx = seg_start + rel_max
                origin_price = float(highs[origin_idx])
        elif len(sh_list) >= 1:
            origin_idx = sh_list[-1].index
            origin_price = float(sh_list[-1].price)
            provisional = True
        else:
            origin_idx = int(np.nanargmax(highs))
            origin_price = float(highs[origin_idx])
            provisional = True
        if origin_price is not None and not math.isfinite(origin_price):
            origin_price = None
            origin_idx = None

        origin_swept = bool(
            origin_idx is not None
            and origin_price is not None
            and np.any(highs[origin_idx + 1 :] > origin_price)
            and np.all(closes[origin_idx + 1 :] <= origin_price)
        )
        last_close = float(closes[-1])
        dist_atr = (
            ((origin_price - last_close) / cur_atr)
            if (origin_price is not None and math.isfinite(last_close) and cur_atr > 0)
            else 0.0
        )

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
    min_bars: int = 14,
    max_scan_bars: int = 96,
    max_box_atr: float = 2.2,
) -> AccumulationBox | None:
    if df.empty or len(df) < min_bars + 15:
        return None
    sub = df.tail(max_scan_bars).reset_index(drop=True)
    n = len(sub)
    closes = sub["close"].to_numpy(dtype=float)
    highs = sub["high"].to_numpy(dtype=float)
    lows = sub["low"].to_numpy(dtype=float)
    atr_arr = atr(sub, period=14).to_numpy(dtype=float)
    cur_atr = float(atr_arr[-1]) if math.isfinite(atr_arr[-1]) and atr_arr[-1] > 0 else _safe_fallback_atr(highs, lows)

    best_box: AccumulationBox | None = None
    tf_m = _context_tf_mins(tf)

    for end_idx in range(n - 1, min_bars - 2, -1):
        box_hi = float(np.max(highs[end_idx - min_bars + 1 : end_idx + 1]))
        box_lo = float(np.min(lows[end_idx - min_bars + 1 : end_idx + 1]))
        if not (math.isfinite(box_hi) and math.isfinite(box_lo)) or (box_hi - box_lo) > max_box_atr * cur_atr:
            continue

        start_idx = end_idx - min_bars + 1
        while start_idx > 0:
            prev_h = float(highs[start_idx - 1])
            prev_l = float(lows[start_idx - 1])
            if not (math.isfinite(prev_h) and math.isfinite(prev_l)):
                break
            cand_hi = max(box_hi, prev_h)
            cand_lo = min(box_lo, prev_l)
            if (cand_hi - cand_lo) <= max_box_atr * cur_atr:
                box_hi = cand_hi
                box_lo = cand_lo
                start_idx -= 1
            else:
                break

        bar_cnt = end_idx - start_idx + 1
        if bar_cnt < min_bars:
            continue
        std_c = float(np.std(closes[start_idx : end_idx + 1]))
        if not math.isfinite(std_c) or std_c <= 1e-9:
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
        atr_val = _safe_fallback_atr(macro_df["high"].to_numpy(dtype=float), macro_df["low"].to_numpy(dtype=float))

    last_close_val = float(closes.iloc[-1])
    if not (math.isfinite(last_close_val) and math.isfinite(e21)):
        stretch_atr = 0.0
    elif macro_bias == "buy":
        stretch_atr = (last_close_val - e21) / atr_val
    elif macro_bias == "sell":
        stretch_atr = (e21 - last_close_val) / atr_val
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
                if np.all(np.isfinite(h_arr)) and np.max(h_arr[mid:]) > np.max(h_arr[:mid]) and np.max(r_tail[mid:]) < np.max(r_tail[:mid]) - 3.0:
                    has_div = True
            else:
                if np.all(np.isfinite(l_arr)) and np.min(l_arr[mid:]) < np.min(l_arr[:mid]) and np.min(r_tail[mid:]) > np.min(r_tail[:mid]) + 3.0:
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
    precomputed_biases: tuple[Bias | None, Bias | None, Bias | None] | None = None,
) -> MarketContextSnapshot:
    m_left = int(macro_swing_left or swing_left)
    if precomputed_biases is not None:
        macro_bias, setup_bias, trigger_bias = precomputed_biases
    else:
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
    snap: MarketContextSnapshot | None,
    *,
    poi_kind: str,
    side: str,
    trigger_tf: str,
    enable_origin_gate: bool = True,
    enable_phase_gate: bool = True,
    enable_accum_gate: bool = True,
    max_breakout_stretch_atr: float = 2.5,
) -> ContextGateDecision:
    if snap is None:
        return ContextGateDecision(
            allowed=True,
            reason="OK",
            origin_ok=True,
            phase_ok=True,
            accum_ok=True,
        )
    origin_ok = True
    phase_ok = True
    accum_ok = True
    reasons: list[str] = []

    is_breakout = poi_kind in ("range_breakout", "liq_breakout")
    is_cont_dir = poi_kind in ("ema_pullback", "range_breakout", "liq_breakout")
    is_sweep_rev = poi_kind in ("sfp_sweep", "key_liquidity_sfp", "v_reversal_breakout", "swing_sweep_div")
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
