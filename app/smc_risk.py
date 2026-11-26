from __future__ import annotations

from datetime import datetime, time, timedelta, timezone
from decimal import Decimal, DecimalException
from typing import Any
from zoneinfo import ZoneInfo

from . import paper_trading
from .paper_trading import PaperTradingError, Side, SymbolSpec

HCM = ZoneInfo("Asia/Ho_Chi_Minh")
SESSION_CHECKPOINT_HOURS: tuple[int, ...] = (0, 7, 14, 19)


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
    limit_fraction: Decimal = Decimal("0.08"),
) -> bool:
    paper_trading._validate_positive_finite(start_equity, "Starting equity")
    paper_trading._validate_positive_finite(
        current_equity, "Current equity", allow_zero=True,
    )
    paper_trading._validate_positive_finite(
        limit_fraction, "Daily loss limit", allow_zero=True,
    )
    try:
        return start_equity - current_equity >= start_equity * limit_fraction
    except DecimalException as exc:
        raise PaperTradingError("Daily loss calculation is invalid.") from exc


BREAK_EVEN_TRIGGER_RR = Decimal("1.2")


def check_break_even_trigger(
    side: Side,
    entry: Decimal,
    stop_loss: Decimal,
    current_price: Decimal,
    offset: Decimal = Decimal("0"),
    trigger_rr: Decimal = BREAK_EVEN_TRIGGER_RR,
) -> tuple[bool, Decimal | None]:
    """
    Kiểm tra điều kiện dời SL về hòa vốn (Break-Even) khi giá chạy đạt `trigger_rr` (mặc định 1.2R cho Swing Intraday).
    - Buy: Đạt trigger_rr khi current_price >= entry + (entry - stop_loss) * trigger_rr. SL mới = entry + offset.
    - Sell: Đạt trigger_rr khi current_price <= entry - (stop_loss - entry) * trigger_rr. SL mới = entry - offset.
    Nếu SL hiện tại đã ở điểm hòa vốn hoặc tốt hơn (buy: sl >= entry; sell: sl <= entry), trả về (False, None).
    """
    paper_trading._validate_side(side)
    paper_trading._validate_positive_finite(entry, "Entry price")
    paper_trading._validate_positive_finite(stop_loss, "Stop Loss")
    paper_trading._validate_positive_finite(current_price, "Current price")
    paper_trading._validate_positive_finite(trigger_rr, "Break-even trigger RR")

    if side == "buy":
        if stop_loss >= entry:
            return False, None
        risk_distance = entry - stop_loss
        if risk_distance <= 0:
            return False, None
        favorable_move = current_price - entry
        if favorable_move >= risk_distance * trigger_rr:
            new_sl = entry + offset
            return True, new_sl
    elif side == "sell":
        if stop_loss <= entry:
            return False, None
        risk_distance = stop_loss - entry
        if risk_distance <= 0:
            return False, None
        favorable_move = entry - current_price
        if favorable_move >= risk_distance * trigger_rr:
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

