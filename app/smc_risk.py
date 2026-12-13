from __future__ import annotations

from datetime import datetime, time, timedelta, timezone
from decimal import Decimal, DecimalException, InvalidOperation
from typing import Any, Callable, Sequence
from zoneinfo import ZoneInfo

import pandas as pd

from . import paper_trading
from .configs import (
    BE_TRIGGER_RR,
    DAILY_LOSS_FRACTION,
    FLOW_DAILY_STOP_R,
    MAX_OPEN_PER_FLOW,
    PRE_NEWS_SHIELD_MIN_PROFIT_R,
    SESSION_CHECKPOINT_HOURS_VN as SESSION_CHECKPOINT_HOURS,
    TRADE_RISK_FRACTION,
    risk_profiles,
)
from .indicators import atr, ema, rsi
from .paper_trading import PaperTradingError, Side, SymbolSpec
from .symbol_specs import CENT_SYMBOL_SPECS

HCM = ZoneInfo("Asia/Ho_Chi_Minh")


def get_current_session_checkpoint(reference_msc: int) -> tuple[datetime, datetime, str]:
    """
    Xác định mốc phiên hiện tại và mốc phiên tiếp theo (theo giờ HCM GMT+7).
    Các mốc reset: 00:00, 07:00, 14:00, 19:00.
    Trả về: (start_dt, next_dt, checkpoint_key)
    """
    dt = datetime.fromtimestamp(reference_msc / 1000, timezone.utc).astimezone(HCM)
    date = dt.date()

    if dt.hour < 7:
        start_hour = 0
        next_dt = datetime.combine(date, time(7, 0), tzinfo=HCM)
    elif dt.hour < 14:
        start_hour = 7
        next_dt = datetime.combine(date, time(14, 0), tzinfo=HCM)
    elif dt.hour < 19:
        start_hour = 14
        next_dt = datetime.combine(date, time(19, 0), tzinfo=HCM)
    else:
        start_hour = 19
        next_dt = datetime.combine(date + timedelta(days=1), time(0, 0), tzinfo=HCM)

    start_dt = datetime.combine(date, time(start_hour, 0), tzinfo=HCM)
    checkpoint_key = f"{date.isoformat()}T{start_hour:02d}:00"
    return start_dt, next_dt, checkpoint_key



def size_volume_for_risk(
    side: Side,
    entry: Decimal,
    stop_loss: Decimal,
    equity: Decimal,
    risk_fraction: Decimal,
    spec: SymbolSpec,
    profit_to_usd: Decimal,
) -> Decimal:
    paper_trading._validate_side(side)
    paper_trading._validate_symbol_spec(spec)
    paper_trading._validate_positive_finite(entry, "Entry price")
    paper_trading._validate_positive_finite(stop_loss, "Stop Loss")
    paper_trading._validate_positive_finite(equity, "Equity")
    paper_trading._validate_positive_finite(risk_fraction, "Risk fraction")
    paper_trading._validate_positive_finite(profit_to_usd, "Profit currency conversion rate")

    try:
        paper_trading._validate_price(entry, spec, "Entry price")
        paper_trading._validate_price(stop_loss, spec, "Stop Loss")
        if (side == "buy" and stop_loss >= entry) or (side == "sell" and stop_loss <= entry):
            raise PaperTradingError("Stop Loss must be on the protective side of entry.")

        risk_budget = equity * risk_fraction
        loss_per_lot = abs(entry - stop_loss) * spec.contract_size * profit_to_usd
        volume_limit = risk_budget / loss_per_lot
        if volume_limit < spec.volume_min:
            raise PaperTradingError("Risk budget cannot support the symbol's minimum volume.")

        capped_volume = min(volume_limit, spec.volume_max)
        volume = spec.volume_min + (
            (capped_volume - spec.volume_min) // spec.volume_step
        ) * spec.volume_step
        return volume
    except DecimalException as exc:
        raise PaperTradingError("Risk sizing calculation is invalid.") from exc


def daily_loss_reached(
    start_equity: Decimal,
    current_equity: Decimal,
    limit_fraction: Decimal | None = None,
) -> bool:
    eff_limit = risk_profiles.DAILY_LOSS_FRACTION if limit_fraction is None else limit_fraction
    paper_trading._validate_positive_finite(start_equity, "Starting equity")
    paper_trading._validate_positive_finite(
        current_equity, "Current equity", allow_zero=True,
    )
    paper_trading._validate_positive_finite(
        eff_limit, "Daily loss limit", allow_zero=True,
    )
    try:
        return start_equity - current_equity >= start_equity * eff_limit
    except DecimalException as exc:
        raise PaperTradingError("Daily loss calculation is invalid.") from exc


BREAK_EVEN_TRIGGER_RR: Decimal = risk_profiles.get_be_trigger_rr_decimal()


def check_break_even_trigger(
    side: Side,
    entry: Decimal,
    stop_loss: Decimal,
    current_price: Decimal,
    offset: Decimal = Decimal("0"),
    trigger_rr: Decimal | None = None,
) -> tuple[bool, Decimal | None]:
    """
    Kiểm tra điều kiện dời SL về hòa vốn (Break-Even) khi giá chạy đạt `trigger_rr`
    (mặc định đọc động từ SSOT `app.configs.risk_profiles.BE_TRIGGER_RR`).
    - Buy: Đạt trigger_rr khi current_price >= entry + (entry - stop_loss) * trigger_rr. SL mới = entry + offset.
    - Sell: Đạt trigger_rr khi current_price <= entry - (stop_loss - entry) * trigger_rr. SL mới = entry - offset.
    Nếu SL hiện tại đã ở điểm hòa vốn hoặc tốt hơn (buy: sl >= entry; sell: sl <= entry), trả về (False, None).
    """
    eff_trigger_rr = risk_profiles.get_be_trigger_rr_decimal() if trigger_rr is None else trigger_rr
    paper_trading._validate_side(side)
    paper_trading._validate_positive_finite(entry, "Entry price")
    paper_trading._validate_positive_finite(stop_loss, "Stop Loss")
    paper_trading._validate_positive_finite(current_price, "Current price")
    paper_trading._validate_positive_finite(eff_trigger_rr, "Break-even trigger RR")

    if side == "buy":
        if stop_loss >= entry:
            return False, None
        risk_distance = entry - stop_loss
        if risk_distance <= 0:
            return False, None
        favorable_move = current_price - entry
        if favorable_move >= risk_distance * eff_trigger_rr:
            new_sl = entry + offset
            return True, new_sl
    elif side == "sell":
        if stop_loss <= entry:
            return False, None
        risk_distance = stop_loss - entry
        if risk_distance <= 0:
            return False, None
        favorable_move = entry - current_price
        if favorable_move >= risk_distance * eff_trigger_rr:
            new_sl = entry - offset
            return True, new_sl

    return False, None


def check_consecutive_losses(
    trades: list[Any],
    max_losses: int = 2,
    cooldown_ms: int = 2 * 3600 * 1000,
    current_time_msc: int | None = None,
) -> tuple[bool, int, int]:
    """
    Kiểm tra chuỗi lệnh thua liên tiếp (consecutive stop losses) để kích hoạt Circuit Breaker.
    - trades: Danh sách PaperTrade sắp xếp theo closed_at_msc giảm dần (mới nhất đầu tiên).
    - Trả về: (in_cooldown: bool, consecutive_loss_count: int, remaining_cooldown_ms: int)
    """
    consecutive_losses = 0
    latest_loss_time_msc: int | None = None

    for trade in trades:
        pnl = getattr(trade, "realized_pnl", Decimal("0"))
        # Lệnh thua nếu PnL âm (khi hòa vốn pnl >= 0 thì không tính là thua)
        is_loss = pnl < 0
        if is_loss:
            consecutive_losses += 1
            if latest_loss_time_msc is None:
                latest_loss_time_msc = getattr(trade, "closed_at_msc", None)
        else:
            # Gặp lệnh hòa vốn (BE) hoặc có lãi thì ngắt chuỗi thua
            break

    if consecutive_losses >= max_losses and latest_loss_time_msc is not None:
        cooldown_end_msc = latest_loss_time_msc + cooldown_ms
        if current_time_msc is not None:
            if current_time_msc < cooldown_end_msc:
                remaining_ms = cooldown_end_msc - current_time_msc
                return True, consecutive_losses, remaining_ms
            return False, consecutive_losses, 0
        return True, consecutive_losses, cooldown_ms

    return False, consecutive_losses, 0


MAX_TP_EXTENSIONS = 3
NEAR_TP_TRIGGER_FRACTION = Decimal("0.85")
PARTIAL_CLOSE_FRACTION = Decimal("0.5")


def compute_partial_close_volume(
    current_volume: Decimal,
    volume_min: Decimal,
    volume_step: Decimal,
    close_fraction: Decimal = PARTIAL_CLOSE_FRACTION,
) -> tuple[Decimal, Decimal]:
    """Tính khối lượng chốt lời một phần (mặc định 50%) sao cho cả phần đóng lẫn phần giữ lại đều >= `volume_min`
    và tròn bội số `volume_step`. Trả về `(partial_volume, remaining_volume)`.
    Nếu khối lượng quá nhỏ không chia tách được (vd 0.01 lot), trả về `(Decimal('0'), current_volume)`.
    """
    if (
        current_volume <= Decimal("0")
        or volume_min <= Decimal("0")
        or volume_step <= Decimal("0")
        or current_volume < volume_min * Decimal("2")
    ):
        return Decimal("0"), current_volume

    raw_part = current_volume * close_fraction
    if raw_part < volume_min:
        partial_vol = volume_min
    else:
        steps = (raw_part - volume_min) // volume_step
        partial_vol = volume_min + steps * volume_step

    remaining_vol = current_volume - partial_vol
    if partial_vol < volume_min or remaining_vol < volume_min:
        return Decimal("0"), current_volume
    return partial_vol, remaining_vol


def check_momentum_tp_extension(
    side: Side,
    entry: Decimal,
    current_sl: Decimal,
    current_tp: Decimal,
    current_price: Decimal,
    frame_15m: pd.DataFrame | None,
    *,
    extension_count: int = 0,
    initial_risk: Decimal | None = None,
    opposing_levels: Sequence[float] = (),
    near_tp_fraction: Decimal = NEAR_TP_TRIGGER_FRACTION,
    max_extensions: int = MAX_TP_EXTENSIONS,
    partial_closed: bool = False,
) -> tuple[bool, Decimal | None, Decimal | None, str]:
    """
    Kiểm tra điều kiện Nới TP kết hợp Khóa Lãi SL (Momentum Ratchet Trailing) khi giá tiệm cận TP:
    1. Vùng kích hoạt: Giá đã đi được >= `near_tp_fraction` (85%) quãng đường từ Entry tới TP hiện tại,
       và số lần nới chưa vượt `max_extensions` (tối đa 3 nấc).
    2. Điều kiện Momentum mạnh trên khung 15m (>= 14 nến):
       - Giá nằm thuận ngoài EMA(20) và RSI(14) có lực thuận chiều (Buy: 55..84, Sell: 16..45).
       - Xung lực nến mở rộng: thân nến cùng chiều của nến vừa đóng / nến hiện tại >= 0.65x ATR(14).
       - Không có râu từ chối mạnh ngược chiều (< 0.55x ATR(14)).
       - Không đâm thẳng vào cản HTF lớn (PDH/PDL/PWH/PWL) nằm sát phía trước TP (< 0.35x ATR).
    3. Hành động đồng thời:
       - Khóa SL lên mức bảo toàn lợi nhuận (nấc 1 khóa >= 68% quãng TP hiện tại ~ +1.22R;
         từ nấc 2 khóa >= 75% quãng TP hiện tại), giữ khoảng thở tối thiểu 0.35x ATR sau giá hiện tại.
       - Nới TP thêm ~0.9R - 1.0x ATR.
    Trả về: (triggered, new_sl, new_tp, reason_summary)
    """
    paper_trading._validate_side(side)
    if current_tp <= Decimal("0") or extension_count >= max_extensions:
        return False, None, None, ""
    if frame_15m is None or frame_15m.empty or len(frame_15m) < 14:
        return False, None, None, ""

    if side == "buy":
        tp_span = current_tp - entry
        favorable = current_price - entry
        if tp_span <= Decimal("0") or current_price >= current_tp:
            return False, None, None, ""
    else:
        tp_span = entry - current_tp
        favorable = entry - current_price
        if tp_span <= Decimal("0") or current_price <= current_tp:
            return False, None, None, ""

    if favorable < tp_span * near_tp_fraction:
        return False, None, None, ""

    try:
        atr_series = atr(frame_15m, period=14)
        ema20_series = ema(frame_15m["close"], 20)
        rsi_series = rsi(frame_15m["close"], 14)
        atr_val = float(atr_series.iloc[-1])
        ema20_val = float(ema20_series.iloc[-1])
        rsi_val = float(rsi_series.iloc[-1])
    except Exception:
        return False, None, None, ""

    if not (atr_val > 0):
        return False, None, None, ""

    px_f = float(current_price)
    tp_f = float(current_tp)
    last_bar = frame_15m.iloc[-1]
    prev_bar = frame_15m.iloc[-2]

    last_o, last_h, last_l, last_c = (
        float(last_bar["open"]),
        float(last_bar["high"]),
        float(last_bar["low"]),
        float(last_bar["close"]),
    )
    prev_o, prev_c = float(prev_bar["open"]), float(prev_bar["close"])

    last_No_pullback_up = px_f > float(frame_15m["close"].iloc[-5])
    last_no_pullback_dn = px_f < float(frame_15m["close"].iloc[-5])

    if side == "buy":
        # Lưu ý: khi 14 nến xanh liên tiếp không có nến đỏ (avg_loss=0), hàm rsi() mặc định trả 50.0;
        # đồng thời sóng Parabolic mạnh thường đẩy RSI lên vùng 80-95 nên không chặn trần trên RSI.
        rsi_bull_ok = rsi_val >= 54.0 or (rsi_val == 50.0 and last_No_pullback_up)
        if px_f <= ema20_val or not rsi_bull_ok:
            return False, None, None, ""
        impulse_atr = max(
            (last_c - last_o) / atr_val,
            (prev_c - prev_o) / atr_val,
            (px_f - last_o) / atr_val,
        )
        adverse_wick_atr = (max(last_h, px_f) - px_f) / atr_val
        if impulse_atr < 0.65 or adverse_wick_atr >= 0.55:
            return False, None, None, ""
        # Kiểm tra cản cứng HTF ngay phía trước TP
        for lvl in opposing_levels:
            if px_f <= float(lvl) <= tp_f + 0.35 * atr_val:
                return False, None, None, ""
    else:
        rsi_bear_ok = rsi_val <= 46.0 or (rsi_val == 50.0 and last_no_pullback_dn)
        if px_f >= ema20_val or not rsi_bear_ok:
            return False, None, None, ""
        impulse_atr = max(
            (last_o - last_c) / atr_val,
            (prev_o - prev_c) / atr_val,
            (last_o - px_f) / atr_val,
        )
        adverse_wick_atr = (px_f - min(last_l, px_f)) / atr_val
        if impulse_atr < 0.65 or adverse_wick_atr >= 0.55:
            return False, None, None, ""
        for lvl in opposing_levels:
            if tp_f - 0.35 * atr_val <= float(lvl) <= px_f:
                return False, None, None, ""

    atr_dec = Decimal(str(round(atr_val, 5)))
    one_r = (
        initial_risk
        if (initial_risk is not None and initial_risk > Decimal("0"))
        else max(tp_span / Decimal("1.8"), atr_dec)
    )
    ext_dist = max(one_r * Decimal("0.9"), atr_dec)
    if partial_closed and extension_count == 0:
        # Đã đút túi 50% khối lượng tại TP1 -> nới rộng khoảng thở SL cho 50% còn lại gồng sóng lớn,
        # chống bị quét bởi nhịp giật hồi tự nhiên sau nến cao trào (như #78362989)
        lock_ratio = Decimal("0.45")
        min_breathing = max(atr_dec * Decimal("0.85"), tp_span * Decimal("0.38"))
    else:
        lock_ratio = Decimal("0.68") if extension_count == 0 else Decimal("0.75")
        # Nếu nến vừa giãn biên mạnh (Climax >= 1.8x ATR), nới khoảng thở lên 0.75x ATR thay vì 0.35x ATR
        breath_mult = Decimal("0.75") if impulse_atr >= 1.8 else Decimal("0.55")
        min_breathing = atr_dec * breath_mult

    if side == "buy":
        new_tp = current_tp + ext_dist
        target_lock_sl = entry + tp_span * lock_ratio
        max_allowed_sl = current_price - min_breathing
        candidate_sl = min(target_lock_sl, max_allowed_sl)
        new_sl = max(current_sl, candidate_sl) if current_sl > Decimal("0") else candidate_sl
        if new_sl >= current_price:
            return False, None, None, ""
    else:
        new_tp = current_tp - ext_dist
        if new_tp <= Decimal("0"):
            return False, None, None, ""
        target_lock_sl = entry - tp_span * lock_ratio
        min_allowed_sl = current_price + min_breathing
        candidate_sl = max(target_lock_sl, min_allowed_sl)
        new_sl = min(current_sl, candidate_sl) if current_sl > Decimal("0") else candidate_sl
        if new_sl <= current_price:
            return False, None, None, ""

    partial_tag = " | Chốt 50% TP1" if partial_closed else ""
    note = f"Nấc {extension_count + 1}/{max_extensions}{partial_tag} | Impulse={impulse_atr:.2f}x ATR | RSI={rsi_val:.1f}"
    return True, new_sl, new_tp, note


DEFENSIVE_PROFIT_LOCK_RATIO = Decimal("0.38")


def check_defensive_profit_lock(
    side: Side,
    entry: Decimal,
    current_sl: Decimal,
    current_tp: Decimal,
    current_price: Decimal,
    frame_15m: pd.DataFrame | None = None,
    *,
    near_tp_fraction: Decimal = NEAR_TP_TRIGGER_FRACTION,
    lock_ratio: Decimal = DEFENSIVE_PROFIT_LOCK_RATIO,
) -> tuple[bool, Decimal | None, str]:
    """Khóa lãi phòng thủ khi giá đã đi >= 85% quãng TP nhưng KHÔNG đủ xung lực để nới TP
    (ví dụ động lượng suy yếu, xuất hiện râu từ chối mạnh, hoặc sát cản cứng HTF):
    - Giữ nguyên `current_tp` để vị thế vẫn có cơ hội khớp đủ 100% TP1.
    - Kéo `SL` từ vùng Hòa vốn (0R) lên khóa `38%` quãng TP (~ +0.68R với lệnh 1.8R),
      đồng thời giữ khoảng thở an toàn tối thiểu `max(0.45x ATR_15m, 30% tp_span)` sau giá hiện tại.
    - Chỉ kích hoạt 1 lần duy nhất (yêu cầu cải thiện SL tối thiểu >= 20% `tp_span`).
    """
    paper_trading._validate_side(side)
    if current_tp <= Decimal("0"):
        return False, None, ""

    if side == "buy":
        tp_span = current_tp - entry
        favorable = current_price - entry
        if tp_span <= Decimal("0") or current_price >= current_tp:
            return False, None, ""
    else:
        tp_span = entry - current_tp
        favorable = entry - current_price
        if tp_span <= Decimal("0") or current_price <= current_tp:
            return False, None, ""

    if favorable < tp_span * near_tp_fraction:
        return False, None, ""

    atr_dec = Decimal("0")
    if frame_15m is not None and not frame_15m.empty and len(frame_15m) >= 14:
        try:
            atr_val = float(atr(frame_15m, period=14).iloc[-1])
            if atr_val > 0:
                atr_dec = Decimal(str(round(atr_val, 5)))
        except Exception:
            atr_dec = Decimal("0")

    min_breathing = max(atr_dec * Decimal("0.45"), tp_span * Decimal("0.30"))
    min_improvement = tp_span * Decimal("0.20")

    if side == "buy":
        target_sl = entry + tp_span * lock_ratio
        max_allowed_sl = current_price - min_breathing
        candidate_sl = min(target_sl, max_allowed_sl)
        if candidate_sl <= entry or candidate_sl >= current_price:
            return False, None, ""
        if current_sl > Decimal("0") and (candidate_sl - current_sl) < min_improvement:
            return False, None, ""
        new_sl = candidate_sl
    else:
        target_sl = entry - tp_span * lock_ratio
        min_allowed_sl = current_price + min_breathing
        candidate_sl = max(target_sl, min_allowed_sl)
        if candidate_sl >= entry or candidate_sl <= current_price:
            return False, None, ""
        if current_sl > Decimal("0") and (current_sl - candidate_sl) < min_improvement:
            return False, None, ""
        new_sl = candidate_sl

    pct = int(round(float(lock_ratio) * 100))
    return True, new_sl, f"Khóa lãi phòng thủ {pct}% quãng TP (Momentum suy yếu / sát cản)"


def classify_close_outcome(
    reason: Any,
    realized_pnl: Any,
    *,
    side: Any = "",
    entry_price: Any = None,
    stop_loss: Any = None,
) -> str:
    """Phân loại ngữ nghĩa kết quả đóng lệnh từ `reason` gốc của DB/MT5:
    - 'take_profit': Chạm TP
    - 'trailing_profit': Chạm SL nhưng SL đã kéo vượt xa Entry để khóa lãi dương (PnL > 0)
    - 'break_even': Chạm SL ngay vùng hòa vốn (+offset nhỏ) hoặc PnL == 0
    - 'manual': Đóng tay
    - 'stop_loss': Cắt lỗ thực sự (PnL < 0)
    """
    raw_reason = str(getattr(reason, "value", reason) or "manual").strip().lower()
    try:
        pnl_val = float(realized_pnl or 0.0)
    except Exception:
        pnl_val = 0.0

    if raw_reason == "take_profit":
        return "take_profit"
    if raw_reason == "manual":
        return "manual"

    if raw_reason == "stop_loss":
        if pnl_val < 0:
            return "stop_loss"
        if pnl_val == 0:
            return "break_even"
        # pnl_val > 0 khi reason == 'stop_loss': phân biệt Break-Even (+offset nhỏ) với Trailing Profit Lock
        try:
            ent = float(entry_price) if entry_price is not None else 0.0
            sl = float(stop_loss) if stop_loss is not None else 0.0
            if ent > 0 and sl > 0:
                rel_lock = abs(sl - ent) / ent
                # BE offset trên mọi mã đều < 0.08% (BTC ~0.04%, XAU ~0.016%, FX ~0.018%),
                # trong khi khóa lãi Trailing đều >= 0.08% (0.15% - 0.80%).
                if rel_lock < 0.0008 and pnl_val <= 0.15:
                    return "break_even"
        except Exception:
            pass
        return "trailing_profit"

    return raw_reason


def get_risk_controls_manifest() -> dict[str, Any]:
    """Bản kê trung thực trạng thái từng lớp quản trị rủi ro (đang bật vs đang bypass có chủ đích)."""
    return {
        "trade_risk_pct": float(risk_profiles.TRADE_RISK_FRACTION * Decimal("100")),
        "max_open_per_flow": int(risk_profiles.MAX_OPEN_PER_FLOW),
        "flow_independence": True,
        "manual_independence": True,
        "protect_manual_positions_default": False,
        "portfolio_total_cap": {
            "status": "disabled_by_design",
            "limit_pct": None,
            "note": "Các luồng độc lập; tổng rủi ro danh mục không bị chặn cứng nhưng được đo công khai tại open_risk.",
        },
        "flow_daily_stop": {
            "status": "active",
            "limit_r": float(risk_profiles.FLOW_DAILY_STOP_R),
            "symbols": ["XAUUSDc", "BTCUSDc", "USTECc", "USOILc"],
        },
        "news_blackout_shield": {"status": "active"},
        "pre_news_be_shield": {"status": "active", "min_profit_r": float(PRE_NEWS_SHIELD_MIN_PROFIT_R)},
        "auto_break_even": {"status": "active", "trigger_r": float(risk_profiles.BE_TRIGGER_RR)},
        "partial_tp_and_runner": {
            "status": "active",
            "trigger_tp_fraction": float(NEAR_TP_TRIGGER_FRACTION),
            "partial_close_fraction": float(PARTIAL_CLOSE_FRACTION),
        },
        "circuit_breaker_consecutive_sl": {
            "status": "bypassed_by_design",
            "note": "Đang tạm bypass theo cấu hình vận hành (docs/BA.md Mục 3.2).",
        },
        "session_loss_limit_8pct": {
            "status": "bypassed_by_design",
            "note": "Đang tạm bypass theo cấu hình vận hành (docs/BA.md Mục 3.2).",
        },
    }


def compute_open_portfolio_risk(
    positions: Sequence[Any],
    *,
    equity_usd: Decimal | float | None = None,
    account_currency: str = "USD",
    spec_resolver: Callable[[str], Any] | None = None,
    profit_to_usd_resolver: Callable[[str, Any], Decimal] | None = None,
) -> dict[str, Any]:
    """Tính tổng rủi ro thực tế đang mở của toàn bộ danh mục tính đến mức SL hiện tại."""
    total_at_risk_usd = Decimal("0")
    at_risk_positions_count = 0
    protected_be_or_profit_count = 0
    unprotected_no_sl_count = 0

    for pos in positions:
        if isinstance(pos, dict):
            sym = str(pos.get("symbol") or "").strip()
            side = str(pos.get("side") or "").strip().lower()
            vol_raw = pos.get("volume", 0)
            entry_raw = pos.get("entry_price", 0)
            sl_raw = pos.get("stop_loss", 0)
            ref_msc = pos.get("opened_at_msc")
        else:
            sym = str(getattr(pos, "symbol", "") or "").strip()
            side = str(getattr(pos, "side", "") or "").strip().lower()
            vol_raw = getattr(pos, "volume", 0)
            entry_raw = getattr(pos, "entry_price", 0)
            sl_raw = getattr(pos, "stop_loss", 0)
            ref_msc = getattr(pos, "opened_at_msc", None)

        try:
            vol = Decimal(str(vol_raw))
            entry = Decimal(str(entry_raw))
            sl = Decimal(str(sl_raw))
        except (InvalidOperation, ValueError, TypeError):
            continue

        if vol <= 0 or entry <= 0:
            continue
        if sl <= Decimal("0"):
            unprotected_no_sl_count += 1
            continue
        if (side == "buy" and sl >= entry) or (side == "sell" and sl <= entry):
            protected_be_or_profit_count += 1
            continue

        sl_dist = abs(entry - sl)
        contract_size = Decimal("1")
        profit_ccy = "USD"
        resolved_spec = None
        if spec_resolver is not None:
            try:
                resolved_spec = spec_resolver(sym)
            except Exception:
                resolved_spec = None
        if resolved_spec is not None:
            contract_size = Decimal(
                str(
                    getattr(resolved_spec, "contract_size", None)
                    or getattr(resolved_spec, "trade_contract_size", None)
                    or "1"
                )
            )
            profit_ccy = str(getattr(resolved_spec, "currency_profit", "USD") or "USD").strip().upper()
        else:
            spec_dict = next(
                (v for k, v in CENT_SYMBOL_SPECS.items() if k.casefold() == sym.casefold()),
                None,
            )
            if spec_dict is not None:
                contract_size = Decimal(str(spec_dict.get("trade_contract_size", "1")))
                profit_ccy = str(spec_dict.get("currency_profit", "USD") or "USD").strip().upper()

        profit_to_usd = Decimal("1")
        if profit_ccy not in ("USD", "USC", "CENT", "CENTS"):
            if profit_to_usd_resolver is not None:
                try:
                    profit_to_usd = Decimal(str(profit_to_usd_resolver(profit_ccy, ref_msc)))
                except Exception:
                    profit_to_usd = Decimal("1")
            elif profit_ccy in ("JPY", "JPC") and "JPY" in sym.upper() and entry > 0:
                profit_to_usd = Decimal("1") / entry

        total_at_risk_usd += vol * sl_dist * contract_size * profit_to_usd
        at_risk_positions_count += 1

    ccy_up = str(account_currency or "USD").strip().upper()
    is_cent = ccy_up in ("USC", "CENT", "CENTS", "EUC")
    at_risk_account = (total_at_risk_usd * Decimal("100")) if is_cent else total_at_risk_usd
    at_risk_pct_equity: float | None = None
    if equity_usd is not None:
        try:
            eq_dec = Decimal(str(equity_usd))
            if eq_dec > 0:
                at_risk_pct_equity = round(float((total_at_risk_usd / eq_dec) * Decimal("100")), 2)
        except Exception:
            at_risk_pct_equity = None

    return {
        "open_positions_count": len(positions),
        "at_risk_positions_count": at_risk_positions_count,
        "protected_be_or_profit_count": protected_be_or_profit_count,
        "unprotected_no_sl_count": unprotected_no_sl_count,
        "account_currency": ccy_up,
        "at_risk_usd": round(float(total_at_risk_usd), 2),
        "at_risk_account": round(float(at_risk_account), 2),
        "at_risk_pct_equity": at_risk_pct_equity,
    }


