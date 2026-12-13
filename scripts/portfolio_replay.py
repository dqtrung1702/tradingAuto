"""Portfolio replay cho Backtest True Live-Parity (RT-06).

`backtest_live_parity.py` mô phỏng TỪNG luồng độc lập rồi cộng lại. Module này replay toàn bộ lệnh ứng viên của mọi luồng
theo thời gian trên MỘT trạng thái chung, áp đúng các cổng vận hành mà live executor (`LiveMT5TradingService`
`_enforce_live_portfolio_guard`) đang thực thi:

  1. Mỗi luồng (flow) chỉ giữ tối đa 1 lệnh mở trên cùng mã (luồng khác KHÔNG ảnh hưởng).
  2. XAU/BTC/USTEC/USOIL: ngắt mạch ngày UTC RIÊNG từng luồng khi lỗ đã chốt của chính luồng đó chạm `-3.0R`.

Đồng thời mô phỏng vốn dùng chung (rủi ro 2% equity mỗi lệnh, lãi kép theo equity lúc vào lệnh) để đo: equity cuối,
max drawdown theo equity, số lệnh mở đồng thời tối đa và rủi ro danh nghĩa đồng thời tối đa. Hàm thuần (không I/O),
nhận đối tượng có thuộc tính của `SimTrade`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import sys
from typing import Any, Iterable

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from app.configs import (
    BTC_SAME_SIDE_SL_COOLDOWN_HOURS as _CFG_BTC_SL_CD_HOURS,
    FLOW_DAILY_STOP_R as _CFG_FLOW_DAILY_STOP_R,
    TRADE_RISK_FRACTION as _CFG_TRADE_RISK_FRACTION,
)

FLOW_DAILY_STOP_R = float(_CFG_FLOW_DAILY_STOP_R)
BTC_SAME_SIDE_SL_COOLDOWN_HOURS = float(_CFG_BTC_SL_CD_HOURS)
RISK_FRACTION = float(_CFG_TRADE_RISK_FRACTION)
DEFAULT_START_EQUITY = 4000.0


def _is_daily_stop_symbol(symbol: str) -> bool:
    up = str(symbol).upper()
    return any(k in up for k in ("XAU", "GOLD", "BTC", "USTEC", "NAS100", "USOIL", "WTI"))


@dataclass
class ReplayResult:
    accepted: list[Any] = field(default_factory=list)
    rejected: list[tuple[Any, str]] = field(default_factory=list)
    start_equity: float = DEFAULT_START_EQUITY
    final_equity: float = DEFAULT_START_EQUITY
    max_drawdown_pct: float = 0.0
    peak_open: int = 0
    peak_open_risk_pct: float = 0.0
    net_r_accepted: float = 0.0
    net_r_rejected: float = 0.0
    tick_exact: int = 0
    ohlc_fallback: int = 0
    per_flow: dict[str, dict[str, float]] = field(default_factory=dict)

    @property
    def return_pct(self) -> float:
        if self.start_equity <= 0:
            return 0.0
        return (self.final_equity / self.start_equity - 1.0) * 100.0


def replay_portfolio(
    trades: Iterable[Any],
    *,
    start_equity: float = DEFAULT_START_EQUITY,
    risk_fraction: float = RISK_FRACTION,
    flow_daily_stop_r: float = FLOW_DAILY_STOP_R,
    btc_sl_cooldown_hours: float = BTC_SAME_SIDE_SL_COOLDOWN_HOURS,
) -> ReplayResult:
    """Replay danh sách lệnh ứng viên (đã sinh độc lập theo từng luồng) trên trạng thái danh mục chung."""
    import pandas as pd

    ordered = sorted(trades, key=lambda t: (t.entry_utc, t.exit_utc))
    res = ReplayResult(start_equity=float(start_equity), final_equity=float(start_equity))

    accepted: list[Any] = []
    # chỉ mục theo (symbol, flow) để kiểm tra nhanh luồng đang bận và lỗ trong ngày
    by_key: dict[tuple[str, str], list[Any]] = {}
    btc_sl_exits_by_flow_side: dict[tuple[str, str], list[Any]] = {}
    cd_delta = pd.Timedelta(hours=float(btc_sl_cooldown_hours)) if btc_sl_cooldown_hours > 0 else None

    for t in ordered:
        sym_up = str(t.symbol).upper()
        fid_up = str(t.flow_id).upper()
        key = (sym_up, fid_up)
        hist = by_key.get(key, [])

        if any(prev.exit_utc > t.entry_utc for prev in hist):
            res.rejected.append((t, "flow_busy"))
            continue

        if _is_daily_stop_symbol(t.symbol):
            day = t.entry_utc.tz_convert("UTC").date() if t.entry_utc.tzinfo else t.entry_utc.date()
            flow_day_r = 0.0
            for prev in hist:
                if prev.exit_utc > t.entry_utc:
                    continue
                pd_day = prev.exit_utc.tz_convert("UTC").date() if prev.exit_utc.tzinfo else prev.exit_utc.date()
                if pd_day == day:
                    flow_day_r += float(prev.r_mult)
            if flow_day_r <= flow_daily_stop_r:
                res.rejected.append((t, "flow_daily_stop"))
                continue

        if cd_delta is not None and "BTC" in sym_up:
            sd = str(getattr(t, "side", "")).strip().lower()
            prev_exits = btc_sl_exits_by_flow_side.get((fid_up, sd), ())
            if any((prev_ex <= t.entry_utc) and (t.entry_utc < prev_ex + cd_delta) for prev_ex in prev_exits):
                res.rejected.append((t, "btc_same_side_sl_cooldown_4h"))
                continue

        accepted.append(t)
        by_key.setdefault(key, []).append(t)
        if cd_delta is not None and "BTC" in sym_up:
            sd = str(getattr(t, "side", "")).strip().lower()
            oc = str(getattr(t, "outcome", "")).strip().upper()
            is_sl = (oc == "SL") if oc else (float(t.r_mult) < -0.05)
            if is_sl and sd in ("buy", "sell"):
                btc_sl_exits_by_flow_side.setdefault((fid_up, sd), []).append(t.exit_utc)

    # Vốn dùng chung + mức đồng thời: duyệt sự kiện theo thời gian (đóng trước mở nếu trùng mốc)
    events: list[tuple[Any, int, int]] = []
    for i, t in enumerate(accepted):
        events.append((t.entry_utc, 1, i))
        events.append((t.exit_utc, 0, i))
    events.sort(key=lambda e: (e[0], e[1]))

    equity = float(start_equity)
    peak_equity = equity
    max_dd = 0.0
    open_now = 0
    eq_at_entry: dict[int, float] = {}
    for _, kind, i in events:
        if kind == 1:
            eq_at_entry[i] = equity
            open_now += 1
            if open_now > res.peak_open:
                res.peak_open = open_now
        else:
            open_now = max(0, open_now - 1)
            equity += float(accepted[i].r_mult) * risk_fraction * eq_at_entry.get(i, equity)
            peak_equity = max(peak_equity, equity)
            if peak_equity > 0:
                max_dd = max(max_dd, (peak_equity - equity) / peak_equity * 100.0)

    res.accepted = accepted
    res.final_equity = equity
    res.max_drawdown_pct = max_dd
    res.peak_open_risk_pct = res.peak_open * risk_fraction * 100.0
    res.net_r_accepted = sum(float(t.r_mult) for t in accepted)
    res.net_r_rejected = sum(float(t.r_mult) for t, _ in res.rejected)
    res.tick_exact = sum(1 for t in accepted if getattr(t, "tick_exact", False))
    res.ohlc_fallback = len(accepted) - res.tick_exact

    for t in ordered:
        fid = str(t.flow_id).upper()
        row = res.per_flow.setdefault(fid, {"candidates": 0.0, "accepted": 0.0, "rejected": 0.0, "net_r": 0.0})
        row["candidates"] += 1
    for t in accepted:
        row = res.per_flow[str(t.flow_id).upper()]
        row["accepted"] += 1
        row["net_r"] += float(t.r_mult)
    for t, _ in res.rejected:
        res.per_flow[str(t.flow_id).upper()]["rejected"] += 1
    return res


def format_replay_report(res: ReplayResult) -> str:
    n_cand = len(res.accepted) + len(res.rejected)
    reasons: dict[str, int] = {}
    for _, why in res.rejected:
        reasons[why] = reasons.get(why, 0) + 1
    reason_txt = ", ".join(f"{k}={v}" for k, v in sorted(reasons.items())) or "không có"
    tick_pct = (res.tick_exact / len(res.accepted) * 100.0) if res.accepted else 0.0
    lines = [
        "\n=== PORTFOLIO REPLAY (trạng thái chung: mỗi luồng 1 lệnh, ngắt mạch ngày -3R riêng từng luồng, vốn dùng chung) ===",
        f"  Ứng viên {n_cand} lệnh -> chấp nhận {len(res.accepted)} | bị cổng danh mục loại {len(res.rejected)} ({reason_txt})",
        f"  Net chấp nhận = {res.net_r_accepted:+.2f}R | Net của các lệnh bị loại = {res.net_r_rejected:+.2f}R",
        f"  Equity {res.start_equity:,.2f} -> {res.final_equity:,.2f} ({res.return_pct:+.2f}%, lãi kép {RISK_FRACTION*100:.0f}%/lệnh) | "
        f"MaxDD theo realized equity (vốn đã chốt) = {res.max_drawdown_pct:.2f}%",
        f"  Đồng thời tối đa: {res.peak_open} lệnh mở (rủi ro danh nghĩa tối đa ≈ {res.peak_open_risk_pct:.0f}% equity)",
        f"  Nguồn giá: {res.tick_exact} lệnh tick thật ({tick_pct:.0f}%) | {res.ohlc_fallback} lệnh suy từ nến OHLC (không phải tick 1:1)",
    ]
    for fid in sorted(res.per_flow):
        row = res.per_flow[fid]
        lines.append(
            f"    [{fid:3s}] ứng viên={int(row['candidates']):3d} chấp nhận={int(row['accepted']):3d} "
            f"loại={int(row['rejected']):3d} Net={row['net_r']:+.2f}R"
        )
    return "\n".join(lines)
