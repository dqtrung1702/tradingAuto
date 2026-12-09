"""Pure SMC signal primitives for OHLC frames containing closed candles."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Literal

import pandas as pd

from app.configs import MAX_COUNTER_EXT_POOL_SCORE, MIN_SWEEP_PENETRATION_ATR
from app.indicators import atr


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


def confirmed_swings(
    frame: pd.DataFrame,
    left: int = 2,
    right: int = 2,
) -> list[SMCSwing]:
    """Return unique, closed-bar pivots with the requested bars on both sides."""
    if frame.empty or left < 1 or right < 1:
        return []

    highs = frame["high"].to_numpy()
    lows = frame["low"].to_numpy()
    swings: list[SMCSwing] = []
    for index in range(left, len(frame) - right):
        high_neighbors = (
            list(highs[index - left : index])
            + list(highs[index + 1 : index + right + 1])
        )
        low_neighbors = (
            list(lows[index - left : index])
            + list(lows[index + 1 : index + right + 1])
        )
        high = float(highs[index])
        low = float(lows[index])
        if high > max(high_neighbors):
            swings.append(SMCSwing(index=index, price=high, kind="high"))
        if low < min(low_neighbors):
            swings.append(SMCSwing(index=index, price=low, kind="low"))

    swings.sort(key=lambda swing: (swing.index, swing.kind))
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

    # Tìm các mốc nến ĐÓNG CỬA vượt qua đỉnh hoặc thủng đáy gần nhất (Breakout / ChOCH)
    last_high_break = -1
    last_low_break = -1
    if "close" in frame.columns and not frame.empty:
        candles_after_high = frame.iloc[last_high.index + 1 :]
        candles_after_low = frame.iloc[last_low.index + 1 :]

        high_breaks = (
            candles_after_high.index[candles_after_high["close"] > last_high.price].tolist()
            if not candles_after_high.empty
            else []
        )
        low_breaks = (
            candles_after_low.index[candles_after_low["close"] < last_low.price].tolist()
            if not candles_after_low.empty
            else []
        )

        last_high_break = max(high_breaks) if high_breaks else -1
        last_low_break = max(low_breaks) if low_breaks else -1

    # Case 1: Uptrend thuần túy (HH + HL)
    if higher_highs and higher_lows:
        # Nếu đã có nến đóng cửa thủng qua đáy Higher Low gần nhất -> Bearish ChOCH
        if last_low_break >= 0 and last_low_break > last_high_break:
            return "sell"
        return "buy"

    # Case 2: Downtrend thuần túy (LH + LL)
    if lower_highs and lower_lows:
        # Nếu đã có nến đóng cửa vượt qua đỉnh Lower High gần nhất -> Bullish ChOCH
        if last_high_break >= 0 and last_high_break > last_low_break:
            return "buy"
        return "sell"

    # Case 3: Nén tam giác / Inside structure (LH + HL)
    if lower_highs and higher_lows:
        # Bứt phá qua đỉnh biên trên -> Bullish Breakout
        if last_high_break >= 0 and last_high_break > last_low_break:
            return "buy"
        # Bứt phá qua đáy biên dưới -> Bearish Breakdown
        if last_low_break >= 0 and last_low_break > last_high_break:
            return "sell"
        # Giá vẫn nằm trong lòng tam giác, kiên nhẫn chờ breakout
        return None

    # Case 4: Mở rộng biên độ / Quét thanh khoản 2 đầu (HH + LL)
    if higher_highs and lower_lows:
        # Nếu có nến đóng cửa tiếp tục bứt phá đỉnh gần nhất
        if last_high_break >= 0 and last_high_break > last_low_break:
            return "buy"
        # Nếu có nến đóng cửa tiếp tục bứt phá đáy gần nhất
        if last_low_break >= 0 and last_low_break > last_high_break:
            return "sell"
        # Nếu chưa có nến vượt biên mới, xem swing gần nhất được tạo ra:
        # Nếu High gần nhất mới hơn Low gần nhất -> Phe mua vừa đẩy sóng -> BUY
        # Nếu Low gần nhất mới hơn High gần nhất -> Phe bán vừa đẩy sóng -> SELL
        if last_high.index > last_low.index:
            return "buy"
        if last_low.index > last_high.index:
            return "sell"

    return None


def determine_h4_bias(frame: pd.DataFrame, **kwargs) -> Bias | None:
    """Keep the H4 API while sharing the confirmed-structure bias rule."""
    return determine_structure_bias(frame, **kwargs)


def determine_h1_bias(frame: pd.DataFrame, **kwargs) -> Bias | None:
    """Determine structure bias from H1 frame."""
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
        if (side == "buy" and close <= broken_swing.price) or (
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

        zones.append(
            SMCZone(
                lower=float(lows[source_index]),
                upper=float(highs[source_index]),
                side=side,
                kind="order_block",
                formed_at=pd.Timestamp(dts[source_index]),
            )
        )

    return zones


def find_displacement_order_blocks(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    min_body_atr: float = 1.0,
) -> list[SMCZone]:
    """Lọc Order Block có nến xung lực đẩy giá thân >= min_body_atr * ATR."""
    obs = find_order_blocks(frame, side, left=left)
    if not obs or len(frame) < 14:
        return []
    atr_s = atr(frame, period=14)
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
    out: list[SMCZone] = []
    for ob in obs:
        idx = dt_to_idx.get(pd.Timestamp(ob.formed_at))
        if idx is None:
            continue
        cur_atr = float(atr_s.iloc[idx]) if pd.notna(atr_s.iloc[idx]) else 0.0
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        hi_i = min(len(frame), idx + 3)
        max_body = max(
            abs(float(frame.iloc[k]["close"]) - float(frame.iloc[k]["open"]))
            for k in range(idx, hi_i)
        )
        if max_body >= min_body_atr * cur_atr:
            out.append(
                SMCZone(
                    lower=ob.lower,
                    upper=ob.upper,
                    side=side,
                    kind="displacement_ob",
                    formed_at=ob.formed_at,
                )
            )
    return out


def find_breaker_blocks(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    max_lookforward: int = 30,
) -> list[SMCZone]:
    """Breaker Block: Order Block ngược chiều bị nến đóng cửa xuyên thủng -> đảo vai hỗ trợ/kháng cự."""
    opp_side: Bias = "sell" if side == "buy" else "buy"
    opp_obs = find_order_blocks(frame, opp_side, left=left)
    if not opp_obs or frame.empty:
        return []
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
    out: list[SMCZone] = []
    for oob in opp_obs:
        o_idx = dt_to_idx.get(pd.Timestamp(oob.formed_at))
        if o_idx is None:
            continue
        for j in range(o_idx + 1, min(len(frame), o_idx + max_lookforward)):
            c_j = float(frame.iloc[j]["close"])
            if (side == "buy" and c_j > oob.upper) or (side == "sell" and c_j < oob.lower):
                out.append(
                    SMCZone(
                        lower=oob.lower,
                        upper=oob.upper,
                        side=side,
                        kind="breaker_ob",
                        formed_at=pd.Timestamp(frame.iloc[j]["datetime"]),
                    )
                )
                break
    out.sort(key=lambda z: z.formed_at)
    return out


def find_inversion_fvgs(
    frame: pd.DataFrame,
    side: Bias,
    max_lookforward: int = 25,
) -> list[SMCZone]:
    """Inversion FVG (IFVG): FVG ngược chiều bị đóng cửa phá thủng hoàn toàn -> đảo vai làm vùng tựa."""
    opp_side: Bias = "sell" if side == "buy" else "buy"
    opp_fvgs = find_fvgs(frame, opp_side)
    if not opp_fvgs or frame.empty:
        return []
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
    out: list[SMCZone] = []
    for oz in opp_fvgs:
        o_idx = dt_to_idx.get(pd.Timestamp(oz.formed_at))
        if o_idx is None:
            continue
        for j in range(o_idx + 1, min(len(frame), o_idx + max_lookforward)):
            c_j = float(frame.iloc[j]["close"])
            if (side == "buy" and c_j > oz.upper) or (side == "sell" and c_j < oz.lower):
                out.append(
                    SMCZone(
                        lower=oz.lower,
                        upper=oz.upper,
                        side=side,
                        kind="ifvg",
                        formed_at=pd.Timestamp(frame.iloc[j]["datetime"]),
                    )
                )
                break
    out.sort(key=lambda z: z.formed_at)
    return out


def find_bpr_fvgs(
    frame: pd.DataFrame,
    side: Bias,
    max_gap_bars: int = 15,
) -> list[SMCZone]:
    """Balanced Price Range (BPR): vùng giao cắt của 2 FVG đối nghịch nhau trong cửa sổ max_gap_bars."""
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
) -> list[SMCZone]:
    """Displacement FVG: FVG có nến giữa bùng nổ >= min_body_atr * ATR và độ rộng gap >= min_gap_atr * ATR."""
    fvgs = find_fvgs(frame, side)
    if not fvgs or len(frame) < 14:
        return []
    atr_s = atr(frame, period=14)
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
    out: list[SMCZone] = []
    for z in fvgs:
        idx = dt_to_idx.get(pd.Timestamp(z.formed_at))
        if idx is None or idx < 2:
            continue
        cur_atr = float(atr_s.iloc[idx]) if pd.notna(atr_s.iloc[idx]) else 0.0
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        mid_bar = frame.iloc[idx - 1]
        mid_body = abs(float(mid_bar["close"]) - float(mid_bar["open"]))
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


def detect_poi_zones_by_kind(
    frame: pd.DataFrame,
    side: Bias,
    poi_kind: str,
    left: int = 2,
) -> list[SMCZone]:
    """Bộ điều phối tìm vùng POI theo tên loại chiến lược."""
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
    if poi_kind == "fvg":
        return find_fvgs(frame, side)
    return find_order_blocks(frame, side, left=left)


@dataclass(frozen=True)
class EnrichedPOI:
    """Vùng cầu/cung Luồng 1 V2 đã chấm chất lượng dòng tiền tổ chức & độ tươi (Freshness)."""

    zone: SMCZone
    width_atr: float
    has_imbalance_or_disp: bool   # OB có đi kèm FVG (>=0.10 ATR) hoặc nến phá vỡ >= 1.05x ATR
    has_ob_fvg_overlap: bool      # Hợp lưu kép OB + FVG chồng lấn
    dr_pos: float                 # Vị trí trong Dealing Range [0.0 = Đáy, 1.0 = Đỉnh]
    prior_touches: int            # Số đợt giá quay lại chạm vùng trước nến hiện tại
    deep_mitigated: bool          # Đã bị chọc xuyên qua mốc cân bằng 50% (CE) ở đợt chạm trước


X1_COMPOSITE_ZONE_KINDS: tuple[str, ...] = (
    "order_block",
    "breaker_ob",
    "ifvg",
    "displacement_fvg",
)


def allowed_l1_zone_kinds(*, ob_only: bool, composite_poi: bool = False) -> set[str] | None:
    """Tập loại vùng cản hợp lệ cho Khe 1 (`L1 / B1 / J1 / X1`):
    - `composite_poi=True` (`XAU X1`): nhận cả 4 mẫu tổ chức (`order_block`, `breaker_ob`, `ifvg`, `displacement_fvg`), vẫn loại `fvg` thường.
    - `ob_only=True` (`GBP L1`, `JPY J1`): chỉ nhận `order_block`.
    - Mặc định (`BTC B1`): nhận cả `order_block` và `fvg`.
    """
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
    """
    Bộ máy lọc vùng POI chuẩn tổ chức cho Luồng 1 V2 (BTC/XAU/GBPUSD):
      1. Institutional OB: Loại bỏ OB yếu nhích qua đỉnh nếu nhịp phá không tạo FVG hoặc nến xung lực >= 1.05 ATR.
      2. Unbroken Fresh POI: Giữ các vùng chưa bị đóng nến xuyên thủng biên xa và chưa bị chạm lặp quá `max_prior_touches` lần
         (mặc định không loại vùng chạm qua mốc 50% CE để đón trọn các cú khớp sâu trong lòng OB/FVG).
      3. Smart Discount Pullback: Khi cấu trúc khung Setup đang hồi ngược chiều Macro (is_counter_local=True),
         chỉ giữ lại các vùng nằm ở nửa chiết khấu/đầu sóng (<= 0.55 cho Buy, >= 0.45 cho Sell) để đón chân sóng gốc.
    """
    n = len(frame)
    if n < 5:
        return []

    sub = frame.tail(65).reset_index(drop=True) if n > 65 else frame.reset_index(drop=True)
    m = len(sub)
    atr_series = atr(sub, period=14).to_numpy(float) if m >= 14 else (sub["high"] - sub["low"]).to_numpy(float)
    valid_atrs = atr_series[pd.notna(atr_series) & (atr_series > 0)]
    fallback_atr = float(valid_atrs[-1]) if len(valid_atrs) > 0 else max(float((sub["high"] - sub["low"]).mean()), 1e-9)

    dr_win = sub.tail(45)
    dr_hi = float(dr_win["high"].max())
    dr_lo = float(dr_win["low"].min())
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
        cl = closes[b_idx]
        if (side == "buy" and cl <= bsw.price) or (side == "sell" and cl >= bsw.price):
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
        src_ts = raw_times[src_idx]
        raw_obs.append(
            SMCZone(
                lower=float(lows[src_idx]),
                upper=float(highs[src_idx]),
                side=side,
                kind="order_block",
                formed_at=src_ts,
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
        # XAU X1 (9m/45m/3h): hợp nhất 4 họ POI tổ chức (Strong OB + Breaker OB + Aligned IFVG + Aligned Disp FVG),
        # loại bỏ FVG thường nhiễu cao; riêng IFVG & Displacement FVG chỉ kích hoạt khi Setup đồng pha Macro (!is_counter_local).
        candidate_zones: list[SMCZone] = list(raw_obs) + find_breaker_blocks(sub, side, left=left)
        if not is_counter_local:
            candidate_zones.extend(find_inversion_fvgs(sub, side))
            candidate_zones.extend(find_displacement_fvgs(sub, side))
    else:
        candidate_zones = raw_obs + raw_fvgs

    out: list[EnrichedPOI] = []
    for z in candidate_zones:
        f_ts = pd.Timestamp(z.formed_at)
        z_idx = time_to_idx.get(f_ts, -1)
        if z_idx < 0 or z_idx >= m - 1:
            continue

        # Không lấy vùng đã bị đóng nến xuyên thủng trên bất kỳ cây nến sau nào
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

        # Tìm thời điểm sóng thực sự bứt thoát khỏi biên vùng cản để bắt đầu đếm các đợt hồi về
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
    return pd.notna(current_atr) and body + 1e-9 >= displacement_atr * current_atr


@dataclass(frozen=True)
class LiquidityPool:
    kind: str  # "pwh", "pwl", "pdh", "pdl", "eqh", "eql", "ny_high", "ny_low", "london_high", "london_low", "session_high", "session_low", "macro_high", "macro_low", "major_high", "major_low", "minor_high", "minor_low"
    price: float
    side: Bias  # "sell" for BSL (Highs to be swept for shorting), "buy" for SSL (Lows to be swept for longing)
    formed_at: pd.Timestamp | None = None
    touch_count: int = 1
    tolerance: float = 0.0
    priority: int = 1  # 1 = VIP Key Liquidity, 2 = HTF Swing / Micro EQH, 3 = Internal Minor Swing
    tier: Literal["major", "internal", "micro"] = "major"
    name: str = ""
    score: float = 0.0
    confluence_tags: tuple[str, ...] = ()
    source_tf: str = ""


@dataclass(frozen=True)
class SFPSweepResult:
    is_sweep: bool
    side: Bias  # "buy" (quét đáy bật lên) hoặc "sell" (quét đỉnh sập xuống)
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
    """
    Xác định & chấm điểm định lượng hệ thống Key Liquidity đa tầng cho Swing Intraday (15m / 1h / 4h):
      - Tier 1 (Major VIP - Base 3.0~3.2đ): External D1/W1/M1 Keys (PMH/PML, D1 Swing/FVG), PWH/PWL,
        PDH/PDL (an toàn qua cuối tuần), NY High/Low phiên trước, EQH/EQL trên Macro (4h) & Setup (1h)
        dùng đúng ATR của từng khung.
      - Tier 1B (Major Session & Macro - Base 2.5~2.6đ): London High/Low (07-12 UTC), Asian High/Low (00-07 UTC),
        Macro 4h Swings.
      - Tier 1C (Setup Swing - Base 2.0đ): Setup 1h Swings.
      - Tier 2 (Micro Engineered - Base 2.8đ): Micro EQH/EQL (>= 2 chạm trong dung sai ATR_15m trên khung Trigger).
      - Tier 3 (Internal IRL - Base 0.5đ): Minor Swings đơn lẻ trên khung Trigger (chỉ dùng làm mục tiêu TP đối ứng,
        không tự kích hoạt vào lệnh độc lập Luồng 2).
      - Điểm thưởng hội tụ (+0.5đ `clustered`): Khi >= 2 loại mỏ cùng chiều hội tụ trong bán kính 0.25 * ATR_setup.
    """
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
    p_closes = prior_bars["close"].to_numpy(float) if not prior_bars.empty else None
    cur_dt = pd.to_datetime(frame_trigger.iloc[last_index]["datetime"], utc=True) if "datetime" in frame_trigger.columns else None

    def _is_intact_since(price: float, side: Bias, since_dt: pd.Timestamp | None, tol_val: float = 0.0) -> bool:
        if p_closes is None or len(p_closes) == 0:
            return True
        if since_dt is not None and has_dt:
            ts_utc = pd.Timestamp(since_dt)
            if ts_utc.tzinfo is None:
                ts_utc = ts_utc.tz_localize("UTC")
            else:
                ts_utc = ts_utc.tz_convert("UTC")
            idx_after = int(p_times.searchsorted(ts_utc, side="right"))
            if idx_after >= len(p_closes):
                return True
            sub_c = p_closes[idx_after:]
        else:
            sub_c = p_closes
        if side == "sell":
            return not (sub_c > price + tol_val).any()
        return not (sub_c < price - tol_val).any()

    # ---------------------------------------------------------
    # 0. External HTF Key Levels từ Daily Liquidity Map (PMH/PML, D1 Swing, D1 FVG/OB)
    # ---------------------------------------------------------
    if external_pools:
        for ep in external_pools:
            if _is_intact_since(ep.price, ep.side, ep.formed_at):
                pools.append(
                    LiquidityPool(
                        kind=ep.kind,
                        price=float(ep.price),
                        side=ep.side,
                        formed_at=ep.formed_at,
                        touch_count=max(1, int(ep.touch_count)),
                        tolerance=0.0,
                        priority=1,
                        tier="major",
                        name=ep.name or f"HTF {ep.kind.upper()} ({ep.price:.2f})",
                        score=float(ep.score) if ep.score > 0 else 3.2,
                        confluence_tags=ep.confluence_tags or (f"ext:{ep.kind}",),
                        source_tf=ep.source_tf or "1d",
                    )
                )

    # ---------------------------------------------------------
    # 1. Phát hiện EQH / EQL theo đúng ATR của từng khung (Macro, Setup, Trigger)
    # ---------------------------------------------------------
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
                    s1_dt = pd.Timestamp(f.iloc[cluster[0].index]["datetime"])
                    dt_val = pd.Timestamp(f.iloc[cluster[-1].index]["datetime"])
                    if not _is_intact_since(eq_price, side, s1_dt, tol_f):
                        continue
                else:
                    dt_val = None
                    sub_after = f.iloc[cluster[0].index + 1 :]
                    if not sub_after.empty:
                        if side == "sell" and (sub_after["close"] > eq_price + tol_f).any():
                            continue
                        if side == "buy" and (sub_after["close"] < eq_price - tol_f).any():
                            continue
                touches = len(cluster)
                sc = base_sc + (0.3 if touches >= 3 else 0.0)
                tags = (f"{pkind}_{source_name}", *(("multi_touch",) if touches >= 3 else ()))
                pools.append(
                    LiquidityPool(
                        kind=pkind,
                        price=eq_price,
                        side=side,  # type: ignore[arg-type]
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

    # ---------------------------------------------------------
    # 2. PWH / PWL, PDH / PDL (an toàn Thứ Hai) & Session High/Low (NY, London, Asian)
    # ---------------------------------------------------------
    if cur_dt is not None and has_dt:
        # 2A. Previous Week High / Low (PWH / PWL) từ Setup hoặc Macro frame
        htf_for_week = setup_frame if (setup_frame is not None and len(setup_frame) >= 30) else macro_frame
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

        # 2B. PDH / PDL & NY Session High/Low của ngày giao dịch thực tế liền trước
        if len(prior_bars) >= 16:
            try:
                curr_date = cur_dt.floor("D")
                p_dates = p_times.dt.floor("D")
                date_counts = p_dates.value_counts()
                valid_prev_dates = sorted([d for d, cnt in date_counts.items() if d < curr_date and cnt >= 8])
                if valid_prev_dates:
                    prev_date = valid_prev_dates[-1]
                    prev_day_mask = (p_dates == prev_date)
                    prev_day_bars = prior_bars[prev_day_mask]
                    prev_day_times = p_times[prev_day_mask]
                    pdh = float(prev_day_bars["high"].max())
                    pdl = float(prev_day_bars["low"].min())
                    pd_end = pd.Timestamp(prev_day_times.iloc[-1])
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

                    ny_mask = (prev_day_times.dt.hour >= 12) & (prev_day_times.dt.hour < 21)
                    ny_bars = prev_day_bars[ny_mask]
                    if len(ny_bars) >= 6:
                        nyh = float(ny_bars["high"].max())
                        nyl = float(ny_bars["low"].min())
                        ny_end = pd.Timestamp(prev_day_times[ny_mask].iloc[-1])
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

                # 2C. Asian Range (00:00-07:00 UTC) & London Range (07:00-12:00 UTC) đã đóng trong ngày hiện tại
                today_mask = (p_dates == curr_date)
                today_bars = prior_bars[today_mask]
                today_times = p_times[today_mask]
                if not today_bars.empty:
                    if cur_dt.hour >= 7:
                        asia_sub = today_bars[today_times.dt.hour < 7]
                        asia_t = today_times[today_times.dt.hour < 7]
                        if len(asia_sub) >= 6:
                            a_high = float(asia_sub["high"].max())
                            a_low = float(asia_sub["low"].min())
                            a_end = pd.Timestamp(asia_t.iloc[-1])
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
                        lon_mask = (today_times.dt.hour >= 7) & (today_times.dt.hour < 12)
                        lon_sub = today_bars[lon_mask]
                        lon_t = today_times[lon_mask]
                        if len(lon_sub) >= 6:
                            l_high = float(lon_sub["high"].max())
                            l_low = float(lon_sub["low"].min())
                            l_end = pd.Timestamp(lon_t.iloc[-1])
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

    # ---------------------------------------------------------
    # 3. HTF Swings tách bạch: Macro (4h - 2.5đ) & Setup (1h - 2.0đ)
    # ---------------------------------------------------------
    for src_tag, htf_frame, base_sc, prio, k_prefix in (
        ("macro", recent_macro, 2.5, 1, "macro"),
        ("setup", recent_setup, 2.0, 2, "major"),
    ):
        if htf_frame is not None and not htf_frame.empty and len(htf_frame) >= 5:
            htf_swings = confirmed_swings(htf_frame, left=swing_left, right=swing_left)
            htf_has_dt = "datetime" in htf_frame.columns
            for s in htf_swings:
                dt_val = pd.Timestamp(htf_frame.iloc[s.index]["datetime"]) if htf_has_dt else None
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

    # ---------------------------------------------------------
    # 4. Trigger TF Minor Swings (Tier: Internal - Chỉ phục vụ mục tiêu TP đối ứng)
    # ---------------------------------------------------------
    trig_swings = confirmed_swings(recent_trigger, left=swing_left, right=swing_left)
    trig_has_dt = "datetime" in recent_trigger.columns
    for s in trig_swings:
        dt_val = pd.Timestamp(recent_trigger.iloc[s.index]["datetime"]) if trig_has_dt else None
        bars_after = recent_trigger.iloc[s.index + 1 :]
        if not bars_after.empty:
            if s.kind == "high" and (bars_after["close"] > s.price).any():
                continue
            if s.kind == "low" and (bars_after["close"] < s.price).any():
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

    # Khử trùng lặp theo (kind, price) & tính điểm thưởng gom cụm (Clustered Key Liquidity)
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
    """Kiểm tra xem cây nến vừa đóng (last candle) có tạo mẫu hình Liquidity Sweep (SFP) chuẩn xác hay không.

    Điều kiện:
    1. BEARISH SFP (Tín hiệu SELL):
       - Nến vừa đóng có High vượt qua đỉnh Swing High gần nhất (High > swing_high).
       - Nhưng Close đóng tụt lại bên dưới đỉnh Swing High (Close < swing_high).
       - Độ thò râu qua đỉnh không quá xa (High - swing_high <= max_penetration_atr * ATR) để tránh runaway breakout.
       - Râu trên (Upper Wick) >= min_wick_body_ratio * Body (từ chối giá mạnh mẽ).

    2. BULLISH SFP (Tín hiệu BUY):
       - Nến vừa đóng có Low đâm thủng đáy Swing Low gần nhất (Low < swing_low).
       - Nhưng Close đóng rút chân quay lại bên trên đáy Swing Low (Close > swing_low).
       - Độ thò râu qua đáy không quá xa (swing_low - Low <= max_penetration_atr * ATR).
       - Râu dưới (Lower Wick) >= min_wick_body_ratio * Body (lực hấp thụ mua mạnh).
    """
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

    # Tìm các swing đã xác nhận trước nến hiện tại
    swings = confirmed_swings(frame.iloc[:last_index], left=swing_left, right=swing_left)
    if not swings:
        return default_res

    high_swings = [s for s in swings if s.kind == "high"]
    low_swings = [s for s in swings if s.kind == "low"]

    # 1. Kiểm tra BEARISH SFP (Sell signal)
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

    # 2. Kiểm tra BULLISH SFP (Buy signal)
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
    """Chọn mục tiêu thanh khoản đối ứng (Draw on Liquidity) tối ưu trong dải [1.5R, 2.5R]."""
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

    # Dự phòng cho trường hợp khung đơn lẻ trong unit test (trả pool VIP đối ứng gần nhất)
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
    """
    Phát hiện mô hình SFP Liquidity Sweep ĐỘC LẬP dựa trên Chấm điểm Hợp lưu Key Liquidity (Swing Intraday):
      1. Chỉ kích hoạt trên các mỏ Key Liquidity thực thụ (`major` và `micro` EQH/EQL) có điểm hợp lưu
         `effective_score >= min_pool_score` (mặc định 2.5đ; loại bỏ hoàn toàn quét đơn lẻ `minor_high/low`).
      2. Hệ số bối cảnh khách quan (đã kiểm chứng trên dữ liệu thực chiến kèm ma sát spread):
         - Cấu trúc Setup 1h đồng thuận Macro 4h (`1h_aligned`): +1.0đ; ngược chiều (`1h_counter`): -1.0đ.
         - Khi `1h_counter`: khóa hẳn trên mã Xu hướng (`allow_counter_setup=False`), bắt buộc nến thuận chiều (`dir_ok`)
           và chặn trần điểm cơ sở cản tĩnh `ext:*` ở `MAX_COUNTER_EXT_POOL_SCORE` (3.15đ) để không lách qua điểm phạt `-1.0`.
         - Độ xuyên quét tối thiểu `min_penetration_atr` (`0.025x ATR`) loại bỏ các pha liếm vi mô vài cent/pip vô nghĩa.
      3. Mục tiêu chốt lời đối ứng (`Draw on Liquidity`): ưu tiên mỏ đối diện gần nhất trong dải `[1.5R, 2.5R]`.
    """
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
    has_dt = "datetime" in prior_bars.columns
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

    # Tính các điểm thưởng/phạt bối cảnh đa khung thời gian (0% cảm tính, 0% nhìn trước tương lai)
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

    # Kiểm tra quét trên các mỏ Key Liquidity hạng MAJOR thực thụ (trong đa khung, loại bỏ cả `internal` lẫn `micro` eqh/eql khung nhỏ)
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
            continue  # mỏ minor đơn lẻ và cụm micro eqh/eql khung Trigger không làm điểm vào lệnh độc lập
        if is_multi_tf and is_counter_setup:
            if not allow_counter_setup:
                continue  # cấm cản tàu ngược sóng Setup 1H/45m trên nhóm tài sản Xu hướng
            if not dir_ok:
                continue  # cấm tuyệt đối mua trên nến đỏ / bán trên nến xanh khi đang ngược sóng Setup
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

    # Trong chế độ đa khung thực chiến, nếu không đạt chuẩn Key Liquidity thì dừng ngay (không fallback swing lẻ)
    if is_multi_tf:
        # Phục vụ hiển thị trạng thái "Rình quét" trên UI: chỉ hiển thị mỏ hạng MAJOR gần nhất cùng chiều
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

    # Chế độ khung đơn (Single-frame fallback phục vụ tương thích unit test tổng hợp)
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
) -> tuple[str | None, str | None]:
    """Khiên Chống Bẫy Thông Minh (Smart Anti-Trap Shield — Mức 2 Cân Bằng Vàng):
    Chặn đúng 3 ổ bẫy kỳ vọng âm nặng nhất đã kiểm chứng trên dữ liệu đa khung:
      1. `dead_rollover_session` / `weekend_crypto_no_mss`: Giờ giao phiên giãn spread (21:00–23:59 UTC = 04:00–07:00 VN)
         và phiên cuối tuần Crypto vào Luồng 1 khi chưa có MSS phá cấu trúc.
      2. `weak_doji_vs_impulse`: Nến kích hoạt Doji mỏng (< 0.08 ATR) hoặc đóng ngược màu đối đầu trực diện
         cây nến xung lực ngược chiều (>= 0.65 ATR hoặc sóng 3 nến >= 1.20 ATR).
      3. `fvg_inducement_under_ob`: Bẫy mồi nhử FVG nông nằm lọt dưới chân Order Block cực trị chưa chạm
         (SL đặt lọt lòng OB phía trên/dưới) kèm nến yếu/thiếu MSS (áp dụng cho BTC & FX, miễn trừ cho XAU/GOLD).

    Trả về `(trap_code, reason)` nếu bị chặn, hoặc `(None, None)` nếu tín hiệu an toàn.
    """
    from .configs import (
        DEAD_ROLLOVER_END_HOUR_UTC,
        DEAD_ROLLOVER_END_MINUTE_UTC,
        DEAD_ROLLOVER_START_HOUR_UTC,
        get_symbol_profile,
    )

    sym_u = str(symbol or "").strip().upper()
    side_l = str(side or "").strip().lower()
    flow_u = str(flow or "").strip().upper()
    sym_prof = get_symbol_profile(sym_u)

    # 1. Cổng phiên mỏng thanh khoản (Rollover 21:00-00:29 UTC = 04:00-07:30 VN & Crypto cuối tuần thiếu MSS)
    if confirm_time is not None:
        ts = pd.Timestamp(confirm_time)
        ts_utc = ts.tz_convert("UTC") if ts.tzinfo is not None else ts.tz_localize("UTC")
        hr_utc = int(ts_utc.hour)
        mn_utc = int(ts_utc.minute)
        wd = int(ts_utc.weekday())
        if hr_utc >= DEAD_ROLLOVER_START_HOUR_UTC or (
            hr_utc == DEAD_ROLLOVER_END_HOUR_UTC and mn_utc < DEAD_ROLLOVER_END_MINUTE_UTC
        ):
            return (
                "dead_rollover_session",
                f"Khiên chống bẫy: Giờ giao phiên mỏng thanh khoản ({hr_utc:02d}:{mn_utc:02d} UTC / 04:00-07:30 VN).",
            )
        wknd_req_mss = sym_prof.weekend_require_mss if sym_prof is not None else any(k in sym_u for k in ("BTC", "ETH"))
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

    body_atr = abs(c_last - o_last) / a
    dir_ok = (c_last > o_last) if side_l == "buy" else (c_last < o_last)
    prev_counter_body = ((o_prev - c_prev) if side_l == "buy" else (c_prev - o_prev)) / a
    prev3_counter_move = ((c_prev3 - c_last) if side_l == "buy" else (c_last - c_prev3)) / a

    # 2. Cổng nến Doji mỏng / ngược màu đối đầu xung lực ngược chiều
    if (not dir_ok or body_atr < 0.08) and (prev_counter_body >= 0.65 or prev3_counter_move >= 1.20):
        return (
            "weak_doji_vs_impulse",
            f"Khiên chống bẫy: Nến kích hoạt mỏng/ngược màu (body={body_atr:.2f} ATR) đối đầu xung lực ngược chiều ({max(prev_counter_body, prev3_counter_move):.2f} ATR).",
        )

    # 3. Cổng Bẫy mồi nhử FVG nông dưới Order Block lớn (điều khiển bởi `sym_prof.enable_fvg_inducement_shield`)
    check_fvg_inducement = (
        sym_prof.enable_fvg_inducement_shield
        if sym_prof is not None
        else ("XAU" not in sym_u and "GOLD" not in sym_u)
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
            obs = find_order_blocks(s_sub, side_l, left=swing_left)  # type: ignore[arg-type]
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
