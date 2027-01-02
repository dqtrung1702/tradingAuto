from __future__ import annotations

from dataclasses import dataclass, field
import math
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
    risk_fraction: float = RISK_FRACTION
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
        if not math.isfinite(self.start_equity) or self.start_equity <= 0:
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
    import pandas as pd

    def _norm_utc(val: Any) -> pd.Timestamp:
        if val is None or pd.isna(val):
            return pd.NaT
        try:
            ts = pd.Timestamp(val)
        except Exception:
            return pd.NaT
        if pd.isna(ts):
            return pd.NaT
        return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")

    def _is_open_trade(tr: Any) -> bool:
        return str(getattr(tr, "outcome", "")).strip().upper() == "OPEN"

    def _safe_exit_utc(tr: Any, en_ts: pd.Timestamp) -> pd.Timestamp:
        ex_ts = _norm_utc(getattr(tr, "exit_utc", None))
        if pd.isna(ex_ts):
            return en_ts
        return ex_ts if ex_ts >= en_ts else en_ts

    def _safe_r(tr: Any) -> float:
        raw_r = getattr(tr, "r_mult", 0.0)
        try:
            rv = float(0.0 if raw_r is None else raw_r)
        except (TypeError, ValueError):
            return 0.0
        return rv if math.isfinite(rv) else 0.0

    valid_trades = [t for t in trades if not pd.isna(_norm_utc(getattr(t, "entry_utc", None)))]
    ordered = sorted(
        valid_trades,
        key=lambda t: (
            _norm_utc(t.entry_utc),
            str(t.symbol).upper(),
            str(t.flow_id).upper(),
            str(getattr(t, "side", "")).strip().lower(),
        ),
    )
    eff_start_eq = float(start_equity) if (math.isfinite(float(start_equity)) and float(start_equity) >= 0.0) else 0.0
    eff_risk_frac = float(risk_fraction) if (math.isfinite(float(risk_fraction)) and float(risk_fraction) >= 0.0) else 0.0
    res = ReplayResult(
        start_equity=eff_start_eq,
        final_equity=eff_start_eq,
        risk_fraction=eff_risk_frac,
    )

    accepted: list[Any] = []
    by_key: dict[tuple[str, str], list[Any]] = {}
    btc_sl_exits_by_flow_side: dict[tuple[str, str], list[pd.Timestamp]] = {}
    eff_cd_hours = float(btc_sl_cooldown_hours) if math.isfinite(float(btc_sl_cooldown_hours)) else 0.0
    eff_daily_stop_r = (
        float(flow_daily_stop_r)
        if math.isfinite(float(flow_daily_stop_r))
        else FLOW_DAILY_STOP_R
    )
    cd_delta = pd.Timedelta(hours=eff_cd_hours) if eff_cd_hours > 0 else None
    cd_reason = f"btc_same_side_sl_cooldown_{eff_cd_hours:g}h"

    for t in ordered:
        sym_up = str(t.symbol).upper()
        fid_up = str(t.flow_id).upper()
        key = (sym_up, fid_up)
        hist = by_key.get(key, [])
        t_en = _norm_utc(t.entry_utc)
        t_ex = _safe_exit_utc(t, t_en)

        if any(_is_open_trade(prev) or _safe_exit_utc(prev, _norm_utc(prev.entry_utc)) > t_en for prev in hist):
            res.rejected.append((t, "flow_busy"))
            continue

        if _is_daily_stop_symbol(t.symbol):
            day = t_en.date()
            flow_day_r = 0.0
            for prev in hist:
                if _is_open_trade(prev):
                    continue
                p_ex = _safe_exit_utc(prev, _norm_utc(prev.entry_utc))
                if p_ex > t_en:
                    continue
                if p_ex.date() == day:
                    flow_day_r += _safe_r(prev)
            if flow_day_r <= eff_daily_stop_r:
                res.rejected.append((t, "flow_daily_stop"))
                continue

        if cd_delta is not None and "BTC" in sym_up:
            sd = str(getattr(t, "side", "")).strip().lower()
            prev_exits = btc_sl_exits_by_flow_side.get((fid_up, sd), ())
            if any((prev_ex <= t_en) and (t_en < prev_ex + cd_delta) for prev_ex in prev_exits):
                res.rejected.append((t, cd_reason))
                continue

        accepted.append(t)
        by_key.setdefault(key, []).append(t)
        if cd_delta is not None and "BTC" in sym_up and not _is_open_trade(t):
            sd = str(getattr(t, "side", "")).strip().lower()
            oc = str(getattr(t, "outcome", "")).strip().upper()
            rv_t = _safe_r(t)
            is_sl = (oc == "SL") if oc else (rv_t < -0.05)
            if is_sl and sd in ("buy", "sell"):
                btc_sl_exits_by_flow_side.setdefault((fid_up, sd), []).append(t_ex)

    events: list[tuple[pd.Timestamp, int, int]] = []
    for i, t in enumerate(accepted):
        t_en = _norm_utc(t.entry_utc)
        t_ex = _safe_exit_utc(t, t_en)
        events.append((t_en, 1, i))
        if not _is_open_trade(t):
            close_kind = 2 if t_ex == t_en else 0
            events.append((t_ex, close_kind, i))
    events.sort(key=lambda e: (e[0], e[1], e[2]))

    equity = eff_start_eq
    peak_equity = equity
    max_dd = 0.0
    open_now = 0
    eq_at_entry: dict[int, float] = {}
    for _, kind, i in events:
        if kind == 1:
            eq_at_entry[i] = max(0.0, equity)
            open_now += 1
            if open_now > res.peak_open:
                res.peak_open = open_now
        else:
            open_now = max(0, open_now - 1)
            r_val = _safe_r(accepted[i])
            risk_base = max(0.0, eq_at_entry.get(i, equity))
            equity = max(0.0, equity + r_val * eff_risk_frac * risk_base)
            peak_equity = max(peak_equity, equity)
            if peak_equity > 0:
                max_dd = max(max_dd, (peak_equity - equity) / peak_equity * 100.0)

    res.accepted = accepted
    res.final_equity = equity
    res.max_drawdown_pct = max_dd
    res.peak_open_risk_pct = res.peak_open * eff_risk_frac * 100.0
    res.net_r_accepted = sum(_safe_r(t) for t in accepted if not _is_open_trade(t))
    res.net_r_rejected = sum(_safe_r(t) for t, _ in res.rejected if not _is_open_trade(t))
    res.tick_exact = sum(1 for t in accepted if getattr(t, "tick_exact", False))
    res.ohlc_fallback = len(accepted) - res.tick_exact

    for t in ordered:
        fid = str(t.flow_id).upper()
        row = res.per_flow.setdefault(fid, {"candidates": 0.0, "accepted": 0.0, "rejected": 0.0, "net_r": 0.0})
        row["candidates"] += 1
    for t in accepted:
        row = res.per_flow[str(t.flow_id).upper()]
        row["accepted"] += 1
        if not _is_open_trade(t):
            row["net_r"] += _safe_r(t)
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
        f"  Equity {res.start_equity:,.2f} -> {res.final_equity:,.2f} ({res.return_pct:+.2f}%, lãi kép {res.risk_fraction*100:.0f}%/lệnh) | "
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
