from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[4]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.sl_drift import compute_rolling_sl_drift
from portfolio_replay import replay_portfolio


def _load_closed_df(path: Path, wanted_flows: set[str] | None) -> tuple[dict[str, Any], pd.DataFrame]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    raw = payload.get("trades") or []
    if not raw:
        return payload, pd.DataFrame()
    df = pd.DataFrame(raw)
    if wanted_flows:
        df = df[df["flow_id"].astype(str).str.upper().isin(wanted_flows)].reset_index(drop=True)
    if df.empty:
        return payload, df
    df = df[df["outcome"].astype(str).str.upper() != "OPEN"].reset_index(drop=True)
    if df.empty:
        return payload, df
    df["entry_utc"] = pd.to_datetime(df["entry_utc"], format="ISO8601", utc=True)
    df["exit_utc"] = pd.to_datetime(df["exit_utc"], format="ISO8601", utc=True)
    df["r_mult"] = df["r_mult"].astype(float)
    df = df.sort_values(["entry_utc", "symbol", "flow_id"]).reset_index(drop=True)
    return payload, df


def _metrics(df: pd.DataFrame) -> dict[str, float]:
    if df.empty:
        return {"n": 0, "net_r": 0.0, "pf": 0.0, "wr_pct": 0.0, "tp_pct": 0.0, "sl_pct": 0.0, "exp_r": 0.0, "mdd_r": 0.0}
    r = df["r_mult"]
    gw = float(r[r > 0].sum())
    gl = float(-r[r < 0].sum())
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    eq = r.cumsum()
    mdd = float((eq.cummax() - eq).max())
    oc = df["outcome"].astype(str).str.upper()
    return {
        "n": int(len(df)),
        "net_r": round(float(r.sum()), 2),
        "pf": pf,
        "wr_pct": round(float(oc.isin(["TP", "TRAIL"]).mean() * 100.0), 1),
        "tp_pct": round(float((oc == "TP").mean() * 100.0), 1),
        "sl_pct": round(float((oc == "SL").mean() * 100.0), 1),
        "exp_r": round(float(r.mean()), 3),
        "mdd_r": round(mdd, 2),
    }


def _to_ns_list(df: pd.DataFrame) -> list[SimpleNamespace]:
    items: list[SimpleNamespace] = []
    for row in df.to_dict(orient="records"):
        items.append(SimpleNamespace(**row))
    return items


def _match_trades(base_df: pd.DataFrame, cand_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, list[tuple[float, float]]]:
    used_cand: set[int] = set()
    matched_pairs: list[tuple[float, float]] = []
    removed_idx: list[int] = []

    cand_by_group: dict[tuple[str, str, str], list[tuple[int, pd.Timestamp, float]]] = {}
    for idx, row in cand_df.iterrows():
        key = (str(row["symbol"]).upper(), str(row["flow_id"]).upper(), str(row["side"]).lower())
        cand_by_group.setdefault(key, []).append((int(idx), row["entry_utc"], float(row["r_mult"])))

    for b_idx, row in base_df.iterrows():
        key = (str(row["symbol"]).upper(), str(row["flow_id"]).upper(), str(row["side"]).lower())
        b_ts = row["entry_utc"]
        b_r = float(row["r_mult"])
        best_c: int | None = None
        best_diff = pd.Timedelta(minutes=16)
        for c_idx, c_ts, c_r in cand_by_group.get(key, ()):
            if c_idx in used_cand:
                continue
            diff = abs(c_ts - b_ts)
            if diff <= pd.Timedelta(minutes=15) and diff < best_diff:
                best_diff = diff
                best_c = c_idx
                best_r = c_r
                if diff == pd.Timedelta(0):
                    break
        if best_c is not None:
            used_cand.add(best_c)
            matched_pairs.append((b_r, best_r))
        else:
            removed_idx.append(int(b_idx))

    added_idx = [int(i) for i in range(len(cand_df)) if int(i) not in used_cand]
    removed_df = base_df.iloc[removed_idx].reset_index(drop=True) if removed_idx else base_df.iloc[0:0]
    added_df = cand_df.iloc[added_idx].reset_index(drop=True) if added_idx else cand_df.iloc[0:0]
    return removed_df, added_df, matched_pairs


def main() -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--candidate", required=True)
    parser.add_argument("--flows", default=None)
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args()

    base_p = Path(args.baseline) if Path(args.baseline).is_absolute() else (ROOT / args.baseline).resolve()
    cand_p = Path(args.candidate) if Path(args.candidate).is_absolute() else (ROOT / args.candidate).resolve()
    wanted = {f.strip().upper() for f in args.flows.split(",") if f.strip()} if args.flows else None

    base_meta, base_df = _load_closed_df(base_p, wanted)
    cand_meta, cand_df = _load_closed_df(cand_p, wanted)

    print("=== A/B BACKTEST LIVE-PARITY & ANTI-OVERFIT VERIFICATION ===")
    print(f"Baseline : {base_p.name} (start_utc={base_meta.get('start_utc')})")
    print(f"Candidate: {cand_p.name} (start_utc={cand_meta.get('start_utc')})")
    if base_meta.get("start_utc") != cand_meta.get("start_utc"):
        print("[WARNING] start_utc mismatch between Baseline and Candidate! Results must share the same window.")

    bm = _metrics(base_df)
    cm = _metrics(cand_df)
    b_rep = replay_portfolio(_to_ns_list(base_df)) if not base_df.empty else None
    c_rep = replay_portfolio(_to_ns_list(cand_df)) if not cand_df.empty else None

    print(f"\n{'Metric':24s} | {'Baseline':>12s} | {'Candidate':>12s} | {'Delta':>12s}")
    print("-" * 68)
    rows = [
        ("Closed Trades (n)", f"{bm['n']}", f"{cm['n']}", f"{cm['n'] - bm['n']:+d}"),
        ("Net R (Flow Sum)", f"{bm['net_r']:+.2f}R", f"{cm['net_r']:+.2f}R", f"{cm['net_r'] - bm['net_r']:+.2f}R"),
        ("Profit Factor (PF)", f"{bm['pf']:.2f}", f"{cm['pf']:.2f}", f"{cm['pf'] - bm['pf']:+.2f}"),
        ("Win Rate (%)", f"{bm['wr_pct']:.1f}%", f"{cm['wr_pct']:.1f}%", f"{cm['wr_pct'] - bm['wr_pct']:+.1f}%"),
        ("Raw SL Rate (%)", f"{bm['sl_pct']:.1f}%", f"{cm['sl_pct']:.1f}%", f"{cm['sl_pct'] - bm['sl_pct']:+.1f}%"),
        ("Expectancy (R/trade)", f"{bm['exp_r']:+.3f}R", f"{cm['exp_r']:+.3f}R", f"{cm['exp_r'] - bm['exp_r']:+.3f}R"),
        ("Max Drawdown (R)", f"{bm['mdd_r']:.2f}R", f"{cm['mdd_r']:.2f}R", f"{cm['mdd_r'] - bm['mdd_r']:+.2f}R"),
    ]
    if b_rep is not None and c_rep is not None:
        rows.extend([
            ("Portfolio Net R", f"{b_rep.net_r_accepted:+.2f}R", f"{c_rep.net_r_accepted:+.2f}R", f"{c_rep.net_r_accepted - b_rep.net_r_accepted:+.2f}R"),
            ("Portfolio Return (%)", f"{b_rep.return_pct:+.1f}%", f"{c_rep.return_pct:+.1f}%", f"{c_rep.return_pct - b_rep.return_pct:+.1f}%"),
            ("Portfolio MaxDD (%)", f"{b_rep.max_drawdown_pct:.1f}%", f"{c_rep.max_drawdown_pct:.1f}%", f"{c_rep.max_drawdown_pct - b_rep.max_drawdown_pct:+.1f}%"),
        ])
    for name, bv, cv, dv in rows:
        print(f"{name:24s} | {bv:>12s} | {cv:>12s} | {dv:>12s}")

    ref_df = base_df if not base_df.empty else cand_df
    h1_ok = False
    h2_ok = False
    if not ref_df.empty:
        mid_ts = ref_df["entry_utc"].min() + (ref_df["entry_utc"].max() - ref_df["entry_utc"].min()) / 2
        bh1 = _metrics(base_df[base_df["entry_utc"] < mid_ts]) if not base_df.empty else _metrics(base_df)
        bh2 = _metrics(base_df[base_df["entry_utc"] >= mid_ts]) if not base_df.empty else _metrics(base_df)
        ch1 = _metrics(cand_df[cand_df["entry_utc"] < mid_ts]) if not cand_df.empty else _metrics(cand_df)
        ch2 = _metrics(cand_df[cand_df["entry_utc"] >= mid_ts]) if not cand_df.empty else _metrics(cand_df)
        h1_ok = (ch1["net_r"] >= bh1["net_r"] - 0.5) and (ch1["n"] == 0 or ch1["pf"] >= min(1.0, bh1["pf"]))
        h2_ok = (ch2["net_r"] >= bh2["net_r"] - 0.5) and (ch2["n"] == 0 or ch2["pf"] >= min(1.0, bh2["pf"]))

        b_te = (
            _metrics(base_df[base_df["tick_exact"].astype(bool)])
            if (not base_df.empty and "tick_exact" in base_df.columns)
            else _metrics(base_df.iloc[0:0])
        )
        c_te = (
            _metrics(cand_df[cand_df["tick_exact"].astype(bool)])
            if (not cand_df.empty and "tick_exact" in cand_df.columns)
            else _metrics(cand_df.iloc[0:0])
        )
        print(f"\n--- WALK-FORWARD & SUBSET STABILITY (Split={mid_ts.strftime('%Y-%m-%d %H:%M UTC')}) ---")
        for lbl, b_sub, c_sub in (
            ("Walk-Forward Half-1", bh1, ch1),
            ("Walk-Forward Half-2", bh2, ch2),
            ("Tick-Exact Only", b_te, c_te),
            ("BUY Side", _metrics(base_df[base_df["side"].astype(str).str.lower() == "buy"]) if not base_df.empty else bm, _metrics(cand_df[cand_df["side"].astype(str).str.lower() == "buy"]) if not cand_df.empty else cm),
            ("SELL Side", _metrics(base_df[base_df["side"].astype(str).str.lower() == "sell"]) if not base_df.empty else bm, _metrics(cand_df[cand_df["side"].astype(str).str.lower() == "sell"]) if not cand_df.empty else cm),
        ):
            print(
                f"  {lbl:20s} | Base: n={b_sub['n']:3d}, Net={b_sub['net_r']:+7.2f}R, PF={b_sub['pf']:4.2f}, WR={b_sub['wr_pct']:4.1f}% "
                f"| Cand: n={c_sub['n']:3d}, Net={c_sub['net_r']:+7.2f}R, PF={c_sub['pf']:4.2f}, WR={c_sub['wr_pct']:4.1f}% "
                f"| dNet={c_sub['net_r'] - b_sub['net_r']:+6.2f}R"
            )

    removed_df, added_df, matched_pairs = _match_trades(base_df, cand_df)
    rem_oc = removed_df["outcome"].astype(str).str.upper() if not removed_df.empty else pd.Series(dtype=str)
    saved_sl = int((rem_oc == "SL").sum()) if not removed_df.empty else 0
    clipped_win = int(rem_oc.isin(["TP", "TRAIL"]).sum()) if not removed_df.empty else 0
    clipped_be = int((rem_oc == "BE").sum()) if not removed_df.empty else 0
    rej_net_r = float(removed_df["r_mult"].sum()) if not removed_df.empty else 0.0
    rej_exp_r = float(removed_df["r_mult"].mean()) if not removed_df.empty else 0.0

    add_oc = added_df["outcome"].astype(str).str.upper() if not added_df.empty else pd.Series(dtype=str)
    add_win = int(add_oc.isin(["TP", "TRAIL"]).sum()) if not added_df.empty else 0
    add_sl = int((add_oc == "SL").sum()) if not added_df.empty else 0
    add_net_r = float(added_df["r_mult"].sum()) if not added_df.empty else 0.0
    add_exp_r = float(added_df["r_mult"].mean()) if not added_df.empty else 0.0

    changed_matched = [(b, c) for b, c in matched_pairs if abs(c - b) > 1e-4]
    matched_delta_r = sum(c - b for b, c in changed_matched)

    print("\n--- TRADE-LEVEL MARGINALATTRIBUTION (AGENTS.md 2.2 & 2.3) ---")
    print(
        f"  Removed (Filtered Out) : n={len(removed_df):3d} | Saved SL={saved_sl:3d} | Clipped Win={clipped_win:3d} | BE={clipped_be:2d} "
        f"| Rejected Net={rej_net_r:+.2f}R | Rejected Expectancy={rej_exp_r:+.3f}R"
    )
    print(
        f"  Added (New/Shifted)    : n={len(added_df):3d} | Added Win={add_win:3d} | Added SL={add_sl:3d} "
        f"| Added Net={add_net_r:+.2f}R | Added Expectancy={add_exp_r:+.3f}R"
    )
    print(
        f"  Matched Entries        : n={len(matched_pairs):3d} (modified exit/sizing={len(changed_matched):3d}, dNet={matched_delta_r:+.2f}R)"
    )

    b_drift = compute_rolling_sl_drift(base_df, time_key="entry_utc", outcome_key="outcome", include_daily_series=False)
    c_drift = compute_rolling_sl_drift(cand_df, time_key="entry_utc", outcome_key="outcome", include_daily_series=False)
    print("\n--- ROLLING SL DRIFT & TAIL CREEP COMPARISON ---")
    print(
        f"  Baseline  : Status={b_drift['drift_status']:19s} | Prior->Tail={b_drift['prior_sl_pct']:4.1f}%->{b_drift['tail_sl_pct']:4.1f}% "
        f"(d={b_drift['tail_sl_delta_pct']:+5.1f}%) | Slope={b_drift['daily_sl_slope_pct_per_day']:+6.2f}%/d | "
        f"TailStreak={b_drift['tail_sl_trade_streak']}t/{b_drift['tail_sl_day_streak']}d"
    )
    print(
        f"  Candidate : Status={c_drift['drift_status']:19s} | Prior->Tail={c_drift['prior_sl_pct']:4.1f}%->{c_drift['tail_sl_pct']:4.1f}% "
        f"(d={c_drift['tail_sl_delta_pct']:+5.1f}%) | Slope={c_drift['daily_sl_slope_pct_per_day']:+6.2f}%/d | "
        f"TailStreak={c_drift['tail_sl_trade_streak']}t/{c_drift['tail_sl_day_streak']}d"
    )

    rej_gate = (len(removed_df) == 0) or (rej_exp_r < 0.0)
    net_gate = cm["net_r"] > bm["net_r"]
    dd_gate = cm["mdd_r"] <= bm["mdd_r"] + 0.25
    wf_gate = h1_ok and h2_ok
    drift_ok = bool(
        (not c_drift["alert"])
        or (
            b_drift["alert"]
            and (
                c_drift["daily_sl_slope_pct_per_day"] <= b_drift["daily_sl_slope_pct_per_day"]
                or c_drift["tail_sl_pct"] <= b_drift["tail_sl_pct"] - 10.0
            )
        )
    )
    start_utc_match = bool(base_meta.get("start_utc") == cand_meta.get("start_utc"))
    all_gates_passed = bool(net_gate and dd_gate and rej_gate and wf_gate and drift_ok and start_utc_match)

    print("\n--- QUANT GOVERNANCE GATES ---")
    print(f"  [1] Net R Improved              : {'PASS' if net_gate else 'FAIL'} ({bm['net_r']:+.2f}R -> {cm['net_r']:+.2f}R)")
    print(f"  [2] MaxDD Not Degraded          : {'PASS' if dd_gate else 'FAIL'} ({bm['mdd_r']:.2f}R -> {cm['mdd_r']:.2f}R)")
    print(f"  [3] Rejected Expectancy < 0     : {'PASS' if rej_gate else 'FAIL'} (Exp={rej_exp_r:+.3f}R, SavedSL={saved_sl} vs ClippedWin={clipped_win})")
    print(f"  [4] Walk-Forward H1 & H2 Stable : {'PASS' if wf_gate else 'FAIL'}")
    print(f"  [5] No New Tail SL Creep        : {'PASS' if drift_ok else 'FAIL'} ({b_drift['drift_status']} -> {c_drift['drift_status']})")
    print(f"  [6] Window start_utc Match      : {'PASS' if start_utc_match else 'FAIL'} ({base_meta.get('start_utc')} vs {cand_meta.get('start_utc')})")

    if args.strict and not all_gates_passed:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
