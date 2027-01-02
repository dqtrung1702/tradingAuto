from __future__ import annotations

import json
import math
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.experimental_flows import resolve_effective_flow_configs
from scripts.portfolio_replay import replay_portfolio

MANIFEST_ROOT = ROOT / "scratch" / "bt_2026_manifests"
OUT_JSON = ROOT / "scratch" / "annual_2026_summary.json"
YEAR_START = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
YEAR_END = datetime(2027, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
H2_START = datetime(2026, 7, 1, 0, 0, 0, tzinfo=timezone.utc)


def _parse_dt(s: str | None) -> datetime | None:
    if not s:
        return None
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _calc_metrics(trades: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(trades)
    if n == 0:
        return {
            "n": 0,
            "tp": 0,
            "trail": 0,
            "be": 0,
            "sl": 0,
            "open": 0,
            "wins": 0,
            "losses": 0,
            "wr_pct": 0.0,
            "pf": 0.0,
            "net_r": 0.0,
            "exp_r": 0.0,
            "gross_win_r": 0.0,
            "gross_loss_r": 0.0,
            "avg_win_r": 0.0,
            "avg_loss_r": 0.0,
            "max_dd_r": 0.0,
            "max_loss_streak": 0,
            "tick_exact_n": 0,
            "tick_pct": 0.0,
            "be_armed_n": 0,
            "partial_n": 0,
            "extended_n": 0,
        }
    tp = sum(1 for t in trades if t["outcome"] == "TP")
    trail = sum(1 for t in trades if t["outcome"] == "TRAIL")
    be = sum(1 for t in trades if t["outcome"] == "BE")
    sl = sum(1 for t in trades if t["outcome"] == "SL")
    op = sum(1 for t in trades if t["outcome"] == "OPEN")
    closed = [t for t in trades if t["outcome"] != "OPEN"]
    wins = [t for t in closed if float(t["r_mult"]) > 0]
    losses = [t for t in closed if float(t["r_mult"]) < 0]
    gross_win = sum(float(t["r_mult"]) for t in wins)
    gross_loss = abs(sum(float(t["r_mult"]) for t in losses))
    net_r = sum(float(t["r_mult"]) for t in closed)
    pf = round(gross_win / gross_loss, 3) if gross_loss > 1e-9 else (99.99 if gross_win > 0 else 0.0)
    wr = round(100.0 * len(wins) / len(closed), 2) if closed else 0.0
    exp_r = round(net_r / len(closed), 4) if closed else 0.0
    avg_win = round(gross_win / len(wins), 3) if wins else 0.0
    avg_loss = round(gross_loss / len(losses), 3) if losses else 0.0

    ordered = sorted(closed, key=lambda x: x["entry_utc"])
    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    streak = 0
    max_streak = 0
    for t in ordered:
        r = float(t["r_mult"])
        eq += r
        if eq > peak:
            peak = eq
        dd = peak - eq
        if dd > max_dd:
            max_dd = dd
        if r < 0:
            streak += 1
            if streak > max_streak:
                max_streak = streak
        else:
            streak = 0

    tick_n = sum(1 for t in trades if t.get("tick_exact"))
    be_armed_n = sum(1 for t in trades if "BE" in (t.get("lifecycle_note") or ""))
    partial_n = sum(1 for t in trades if "Part50%" in (t.get("lifecycle_note") or ""))
    extended_n = sum(1 for t in trades if "Ext" in (t.get("lifecycle_note") or ""))
    return {
        "n": n,
        "closed_n": len(closed),
        "tp": tp,
        "trail": trail,
        "be": be,
        "sl": sl,
        "open": op,
        "wins": len(wins),
        "losses": len(losses),
        "wr_pct": wr,
        "pf": pf,
        "net_r": round(net_r, 3),
        "exp_r": exp_r,
        "gross_win_r": round(gross_win, 3),
        "gross_loss_r": round(gross_loss, 3),
        "avg_win_r": avg_win,
        "avg_loss_r": avg_loss,
        "max_dd_r": round(max_dd, 3),
        "max_loss_streak": max_streak,
        "tick_exact_n": tick_n,
        "tick_pct": round(100.0 * tick_n / n, 1),
        "be_armed_n": be_armed_n,
        "partial_n": partial_n,
        "extended_n": extended_n,
    }


def _to_sim_trade(t: dict[str, Any]) -> SimpleNamespace:
    return SimpleNamespace(
        symbol=t["symbol"],
        flow_id=t["flow_id"],
        side=t["side"],
        entry_utc=_parse_dt(t["entry_utc"]),
        exit_utc=_parse_dt(t["exit_utc"]),
        entry=float(t["entry"]),
        sl=float(t["sl"]),
        final_sl=float(t["final_sl"]),
        tp=float(t["tp"]),
        final_tp=float(t["final_tp"]),
        exit_px=float(t["exit_px"]),
        risk=float(t["risk"]),
        volume=float(t["volume"]),
        outcome=t["outcome"],
        r_mult=float(t["r_mult"]),
        tick_exact=bool(t.get("tick_exact", False)),
        note=t.get("note", ""),
        lifecycle_note=t.get("lifecycle_note", ""),
    )


def _session_bucket(dt: datetime) -> str:
    h = dt.hour
    if 0 <= h < 7:
        return "Asia (00-07 UTC)"
    if 7 <= h < 13:
        return "London (07-13 UTC)"
    if 13 <= h < 21:
        return "New York (13-21 UTC)"
    return "Late/Rollover (21-24 UTC)"


def main() -> int:
    cfgs = {c.flow_id: c for c in resolve_effective_flow_configs()}
    manifest_files = sorted(MANIFEST_ROOT.rglob("run_*.json"))
    if not manifest_files:
        print("NO_MANIFESTS_FOUND")
        return 1

    latest_by_flow: dict[str, tuple[str, list[dict[str, Any]]]] = {}
    dq_by_sym: dict[str, dict[str, Any]] = {}
    manifest_paths: list[str] = []

    for mf in manifest_files:
        data = json.loads(mf.read_text(encoding="utf-8"))
        manifest_paths.append(str(mf.relative_to(ROOT)))
        gen_ts = data.get("generated_at_utc", "")
        for sym, dq in (data.get("data_quality_by_symbol") or {}).items():
            dq_by_sym[sym] = dq
        exp_flows = (data.get("config_snapshot") or {}).get("experimental_flows") or {}
        trades_by_flow: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for tr in data.get("trades") or []:
            trades_by_flow[tr["flow_id"]].append(tr)
        for fid in exp_flows:
            prev = latest_by_flow.get(fid)
            if prev is None or gen_ts >= prev[0]:
                latest_by_flow[fid] = (gen_ts, trades_by_flow.get(fid, []))

    missing_flows = sorted(set(cfgs.keys()) - set(latest_by_flow.keys()))
    all_raw_trades: list[dict[str, Any]] = []
    excluded_2027: list[dict[str, Any]] = []
    all_2026_trades: list[dict[str, Any]] = []

    for fid, (_, trs) in latest_by_flow.items():
        for t in trs:
            all_raw_trades.append(t)
            edt = _parse_dt(t["entry_utc"])
            if edt is not None and YEAR_START <= edt < YEAR_END:
                all_2026_trades.append(t)
            elif edt is not None and edt >= YEAR_END:
                excluded_2027.append(t)

    all_2026_trades.sort(key=lambda x: x["entry_utc"])

    per_flow: dict[str, Any] = {}
    for fid in sorted(cfgs.keys(), key=lambda x: (x[0], int(x[1:]) if x[1:].isdigit() else 999)):
        cfg = cfgs[fid]
        f_trades = [t for t in all_2026_trades if t["flow_id"] == fid]
        h1_trades = [t for t in f_trades if _parse_dt(t["entry_utc"]) < H2_START]
        h2_trades = [t for t in f_trades if _parse_dt(t["entry_utc"]) >= H2_START]
        m_full = _calc_metrics(f_trades)
        m_h1 = _calc_metrics(h1_trades)
        m_h2 = _calc_metrics(h2_trades)
        m_tick = _calc_metrics([t for t in f_trades if t.get("tick_exact")])
        m_ohlc = _calc_metrics([t for t in f_trades if not t.get("tick_exact")])
        sl_trades = [t for t in f_trades if t["outcome"] == "SL"]
        severe_sl_n = sum(1 for t in sl_trades if float(t["r_mult"]) < -1.15)
        extra_sl_drift_r = round(sum(max(0.0, abs(float(t["r_mult"])) - 1.0) for t in sl_trades), 3)

        if m_full["n"] < 10:
            wf_status = "LOW_SAMPLE"
        elif m_h1["net_r"] > 0 and m_h2["net_r"] > 0:
            wf_status = "BOTH_POS"
        elif m_h1["net_r"] < 0 and m_h2["net_r"] < 0:
            wf_status = "BOTH_NEG"
        elif m_h1["net_r"] >= 0 and m_h2["net_r"] < 0:
            wf_status = "H1_POS_H2_NEG"
        else:
            wf_status = "H1_NEG_H2_POS"

        per_flow[fid] = {
            "flow_id": fid,
            "symbol": cfg.symbol,
            "name": cfg.name,
            "poi_kind": cfg.poi_kind,
            "tf": f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}",
            "enabled": bool(cfg.enabled),
            "live_mode": bool(cfg.live_mode),
            "full": m_full,
            "h1": m_h1,
            "h2": m_h2,
            "tick_exact": m_tick,
            "ohlc_fallback": m_ohlc,
            "severe_sl_n": severe_sl_n,
            "extra_sl_drift_r": extra_sl_drift_r,
            "wf_status": wf_status,
        }

    by_symbol: dict[str, Any] = {}
    for sym in sorted({c.symbol for c in cfgs.values()}):
        s_trades = [t for t in all_2026_trades if t["symbol"] == sym]
        h1_t = [t for t in s_trades if _parse_dt(t["entry_utc"]) < H2_START]
        h2_t = [t for t in s_trades if _parse_dt(t["entry_utc"]) >= H2_START]
        by_symbol[sym] = {
            "flows_count": sum(1 for c in cfgs.values() if c.symbol == sym),
            "live_flows_count": sum(1 for c in cfgs.values() if c.symbol == sym and c.live_mode),
            "full": _calc_metrics(s_trades),
            "h1": _calc_metrics(h1_t),
            "h2": _calc_metrics(h2_t),
        }

    by_strategy: dict[str, Any] = {}
    for pk in sorted({c.poi_kind for c in cfgs.values()}):
        fids = {fid for fid, c in cfgs.items() if c.poi_kind == pk}
        st_trades = [t for t in all_2026_trades if t["flow_id"] in fids]
        by_strategy[pk] = {
            "flows": sorted(fids),
            "full": _calc_metrics(st_trades),
        }

    by_month: dict[str, Any] = {}
    for m in range(1, 13):
        key = f"2026-{m:02d}"
        mt = [t for t in all_2026_trades if t["entry_utc"].startswith(key)]
        by_month[key] = _calc_metrics(mt)

    by_quarter: dict[str, Any] = {}
    for q in range(1, 5):
        months = {f"2026-{m:02d}" for m in range((q - 1) * 3 + 1, q * 3 + 1)}
        qt = [t for t in all_2026_trades if t["entry_utc"][:7] in months]
        by_quarter[f"Q{q}"] = _calc_metrics(qt)

    by_session: dict[str, Any] = {}
    sess_groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for t in all_2026_trades:
        dt = _parse_dt(t["entry_utc"])
        if dt is not None:
            sess_groups[_session_bucket(dt)].append(t)
    for sb, trs in sorted(sess_groups.items()):
        by_session[sb] = _calc_metrics(trs)

    by_side = {
        "buy": _calc_metrics([t for t in all_2026_trades if t["side"] == "buy"]),
        "sell": _calc_metrics([t for t in all_2026_trades if t["side"] == "sell"]),
    }

    by_source = {
        "tick_exact": _calc_metrics([t for t in all_2026_trades if t.get("tick_exact")]),
        "ohlc_fallback": _calc_metrics([t for t in all_2026_trades if not t.get("tick_exact")]),
    }

    live_fids = {fid for fid, c in cfgs.items() if c.live_mode}
    paper_fids = {fid for fid, c in cfgs.items() if not c.live_mode}
    live_trades = [t for t in all_2026_trades if t["flow_id"] in live_fids]
    paper_trades = [t for t in all_2026_trades if t["flow_id"] in paper_fids]

    def _run_replay(trs: list[dict[str, Any]]) -> dict[str, Any]:
        if not trs:
            return {}
        sim = [_to_sim_trade(t) for t in trs]
        res = replay_portfolio(sim)
        rej_reasons: dict[str, int] = defaultdict(int)
        for item in res.rejected:
            reason = getattr(item, "reason", None) or (item[1] if isinstance(item, tuple) and len(item) > 1 else "unknown")
            rej_reasons[str(reason)] += 1
        return {
            "total_signals": len(trs),
            "accepted": len(res.accepted),
            "rejected": len(res.rejected),
            "net_r_accepted": round(res.net_r_accepted, 3),
            "initial_equity": round(getattr(res, "initial_equity", 100.0), 2),
            "final_equity": round(res.final_equity, 2),
            "return_pct": round(res.return_pct, 2),
            "max_drawdown_pct": round(res.max_drawdown_pct, 2),
            "peak_open": res.peak_open,
            "peak_open_risk_pct": round(res.peak_open_risk_pct, 2),
            "reject_reasons": dict(sorted(rej_reasons.items(), key=lambda x: -x[1])),
        }

    portfolio_all = _run_replay(all_2026_trades)
    portfolio_live = _run_replay(live_trades)
    portfolio_paper = _run_replay(paper_trades)

    positive_fids = {fid for fid, d in per_flow.items() if d["full"]["net_r"] > 0 and d["full"]["pf"] >= 1.15 and d["wf_status"] == "BOTH_POS"}
    portfolio_core_wf = _run_replay([t for t in all_2026_trades if t["flow_id"] in positive_fids])

    summary = {
        "manifests_used": manifest_paths,
        "flows_covered": len(latest_by_flow),
        "missing_flows": missing_flows,
        "excluded_2027_trades_count": len(excluded_2027),
        "overall_independent": _calc_metrics(all_2026_trades),
        "overall_h1": _calc_metrics([t for t in all_2026_trades if _parse_dt(t["entry_utc"]) < H2_START]),
        "overall_h2": _calc_metrics([t for t in all_2026_trades if _parse_dt(t["entry_utc"]) >= H2_START]),
        "live_subset_independent": _calc_metrics(live_trades),
        "paper_subset_independent": _calc_metrics(paper_trades),
        "portfolio_all_34": portfolio_all,
        "portfolio_live_only": portfolio_live,
        "portfolio_paper_only": portfolio_paper,
        "portfolio_wf_both_pos_pf115": {
            "flows": sorted(positive_fids),
            "replay": portfolio_core_wf,
        },
        "per_flow": per_flow,
        "by_symbol": by_symbol,
        "by_strategy": by_strategy,
        "by_month": by_month,
        "by_quarter": by_quarter,
        "by_session": by_session,
        "by_side": by_side,
        "by_source": by_source,
        "data_quality_by_symbol": dq_by_sym,
    }

    OUT_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"WROTE {OUT_JSON}")
    print(f"Flows covered: {len(latest_by_flow)}/34 | Missing: {missing_flows} | Excluded 2027: {len(excluded_2027)}")
    ov = summary["overall_independent"]
    print(f"OVERALL 2026 (34 flows independent): n={ov['n']} | WR={ov['wr_pct']}% | PF={ov['pf']} | Net={ov['net_r']:+.2f}R | MaxDD={ov['max_dd_r']:.2f}R")
    print(f"PORTFOLIO ALL 34: {portfolio_all}")
    print(f"PORTFOLIO LIVE ONLY ({len(live_fids)} flows): {portfolio_live}")
    print(f"PORTFOLIO WF BOTH_POS PF>=1.15 ({len(positive_fids)} flows): {portfolio_core_wf}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
