from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.configs.macro_calendar_config import resolve_symbol_currencies
from app.configs.risk_profiles import get_risk_profile

TICKS_DIR = ROOT / "data" / "parquet_ticks"
BASELINE_DIR = ROOT / "scratch" / "bt_baseline"

BANK_HOLIDAYS_2026: dict[str, set[str]] = {
    "USD": {
        "2026-01-01",
        "2026-01-19",
        "2026-02-16",
        "2026-04-03",
        "2026-05-25",
        "2026-06-19",
        "2026-07-03",
        "2026-09-07",
        "2026-10-12",
        "2026-11-11",
        "2026-11-26",
        "2026-12-25",
    },
    "EUR": {
        "2026-01-01",
        "2026-04-03",
        "2026-04-06",
        "2026-05-01",
        "2026-05-14",
        "2026-05-25",
        "2026-12-24",
        "2026-12-25",
        "2026-12-26",
        "2026-12-31",
    },
    "GBP": {
        "2026-01-01",
        "2026-04-03",
        "2026-04-06",
        "2026-05-04",
        "2026-05-25",
        "2026-08-31",
        "2026-12-25",
        "2026-12-28",
    },
    "JPY": {
        "2026-01-01",
        "2026-01-02",
        "2026-01-12",
        "2026-02-11",
        "2026-02-23",
        "2026-03-20",
        "2026-04-29",
        "2026-05-04",
        "2026-05-05",
        "2026-05-06",
        "2026-07-20",
        "2026-08-11",
        "2026-09-21",
        "2026-09-22",
        "2026-09-23",
        "2026-10-12",
        "2026-11-03",
        "2026-11-23",
        "2026-12-31",
    },
}

BREAKOUT_TREND_KINDS = {
    "liq_breakout",
    "range_breakout",
    "v_reversal_breakout",
    "ema_pullback",
}

MEDIAN_SPREAD_BASELINE: dict[str, float] = {
    "XAUUSDc": 0.24,
    "EURUSDc": 0.0001,
    "GBPUSDc": 0.0001,
    "USDJPYc": 0.01,
    "BTCUSDc": 10.0,
    "USOILc": 0.014,
    "USTECc": 1.12,
}


MAJOR_GLOBAL_FREEZE_DATES_2026: set[str] = {
    "2026-01-01",
    "2026-04-03",
    "2026-11-26",
    "2026-12-24",
    "2026-12-25",
    "2026-12-26",
    "2026-12-31",
}


def holiday_ccys_on_date(date_str: str) -> set[str]:
    return {ccy for ccy, dates in BANK_HOLIDAYS_2026.items() if date_str in dates}


def is_multi_bank_holiday_for_symbol(symbol: str, date_str: str, *, include_btc: bool = False) -> bool:
    if not include_btc and "BTC" in symbol.upper():
        return False
    ccys = holiday_ccys_on_date(date_str)
    return len(ccys) >= 2


def is_major_freeze_for_symbol(symbol: str, date_str: str, *, include_btc: bool = False) -> bool:
    if not include_btc and "BTC" in symbol.upper():
        return False
    return date_str in MAJOR_GLOBAL_FREEZE_DATES_2026


def is_red_holiday_for_symbol(symbol: str, date_str: str, *, include_btc: bool = False) -> bool:
    if not include_btc and "BTC" in symbol.upper():
        return False
    ccys = holiday_ccys_on_date(date_str)
    return ("USD" in ccys) or (len(ccys) >= 2)


def is_yellow_holiday_for_symbol(symbol: str, date_str: str) -> bool:
    if "BTC" in symbol.upper():
        return False
    ccys = holiday_ccys_on_date(date_str)
    if not ccys or ("USD" in ccys) or (len(ccys) >= 2):
        return False
    sym_ccys = resolve_symbol_currencies(symbol)
    return bool(sym_ccys & ccys)


def enrich_trades_with_tick_spread(trades: list[dict[str, Any]], flow_kinds: dict[str, str]) -> list[dict[str, Any]]:
    by_sym_day: dict[tuple[str, str], list[int]] = defaultdict(list)
    enriched = [dict(t) for t in trades]
    dts = [pd.Timestamp(t["entry_utc"]) for t in enriched]
    mid_dt = min(dts) + (max(dts) - min(dts)) / 2 if dts else pd.Timestamp("2026-10-23T00:00:00+00:00")
    for idx, t in enumerate(enriched):
        dt = dts[idx]
        t["_dt"] = dt
        t["_date"] = dt.strftime("%Y-%m-%d")
        t["_half"] = 1 if dt < mid_dt else 2
        t["_poi_kind"] = flow_kinds.get(str(t["flow_id"]).upper(), "")
        t["_entry_msc"] = int(dt.timestamp() * 1000)
        t["_spread"] = None
        by_sym_day[(str(t["symbol"]).upper(), dt.strftime("%Y%m%d"))].append(idx)

    for (sym_up, ymd), idxs in by_sym_day.items():
        pfile = TICKS_DIR / sym_up / f"{ymd}.parquet"
        if not pfile.exists():
            continue
        try:
            df = pd.read_parquet(pfile, columns=["time_msc", "bid", "ask"])
        except Exception:
            continue
        if df.empty:
            continue
        tm = df["time_msc"].to_numpy(dtype=np.int64)
        bid = df["bid"].to_numpy(dtype=np.float64)
        ask = df["ask"].to_numpy(dtype=np.float64)
        for idx in idxs:
            em = enriched[idx]["_entry_msc"]
            pos = int(np.searchsorted(tm, em, side="left"))
            if pos >= len(tm):
                pos = len(tm) - 1
            elif pos > 0 and abs(tm[pos - 1] - em) < abs(tm[pos] - em):
                pos = pos - 1
            if abs(tm[pos] - em) <= 30_000:
                sp = float(ask[pos] - bid[pos])
                if np.isfinite(sp) and sp >= 0:
                    enriched[idx]["_spread"] = sp

    for t in enriched:
        sp = t["_spread"]
        risk = float(t.get("risk") or 0.0)
        base_sp = MEDIAN_SPREAD_BASELINE.get(t["symbol"], float(get_risk_profile(t["symbol"]).spread_cost) or 1e-6)
        t["_spread_to_sl"] = (sp / risk) if (sp is not None and risk > 0) else 0.0
        t["_spread_mult"] = (sp / base_sp) if (sp is not None and base_sp > 0) else 0.0
    return enriched


def calc_metrics(trades: list[dict[str, Any]], weights: list[float] | None = None) -> dict[str, Any]:
    closed = []
    for i, t in enumerate(trades):
        if t.get("outcome") == "OPEN":
            continue
        w = 1.0 if weights is None else weights[i]
        if w <= 0:
            continue
        closed.append((t, float(t["r_mult"]) * w, w))
    n = len(closed)
    if n == 0:
        return {"n": 0, "net_r": 0.0, "pf": 0.0, "wr": 0.0, "dd": 0.0, "exp": 0.0}
    rs = [r for _, r, _ in closed]
    gw = sum(r for r in rs if r > 0)
    gl = abs(sum(r for r in rs if r < 0))
    pf = gw / gl if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    wins = sum(1 for t, _, _ in closed if t["outcome"] in ("TP", "TRAIL"))
    wr = wins / n * 100.0
    eq = pk = dd = 0.0
    for _, r, _ in sorted(closed, key=lambda x: x[0]["entry_utc"]):
        eq += r
        pk = max(pk, eq)
        dd = max(dd, pk - eq)
    return {
        "n": n,
        "net_r": round(sum(rs), 2),
        "pf": round(pf, 3),
        "wr": round(wr, 1),
        "dd": round(dd, 2),
        "exp": round(sum(rs) / n, 4),
    }


def eval_filter(label: str, trades: list[dict[str, Any]], weight_fn) -> dict[str, Any]:
    ws = [float(weight_fn(t)) for t in trades]
    kept_m = calc_metrics(trades, ws)
    rej = [t for t, w in zip(trades, ws) if w <= 0 and t.get("outcome") != "OPEN"]
    rej_m = calc_metrics(rej)
    saved_sl = sum(1 for t in rej if t["outcome"] == "SL")
    clipped_win = sum(1 for t in rej if t["outcome"] in ("TP", "TRAIL"))
    h1_t = [t for t in trades if t["_half"] == 1]
    h2_t = [t for t in trades if t["_half"] == 2]
    h1_w = [w for t, w in zip(trades, ws) if t["_half"] == 1]
    h2_w = [w for t, w in zip(trades, ws) if t["_half"] == 2]
    h1_m = calc_metrics(h1_t, h1_w)
    h2_m = calc_metrics(h2_t, h2_w)
    h1_rej = calc_metrics([t for t, w in zip(h1_t, h1_w) if w <= 0 and t.get("outcome") != "OPEN"])
    h2_rej = calc_metrics([t for t, w in zip(h2_t, h2_w) if w <= 0 and t.get("outcome") != "OPEN"])
    return {
        "label": label,
        "kept": kept_m,
        "rej": rej_m,
        "saved_sl": saved_sl,
        "clipped_win": clipped_win,
        "h1": h1_m,
        "h2": h2_m,
        "h1_rej": h1_rej,
        "h2_rej": h2_rej,
    }


def print_row(res: dict[str, Any], base_net: float) -> None:
    k = res["kept"]
    r = res["rej"]
    dnet = k["net_r"] - base_net
    print(
        f"{res['label']:36s} | n={k['n']:4d} | Net={k['net_r']:+7.2f}R ({dnet:+6.2f}) | "
        f"PF={k['pf']:.3f} | WR={k['wr']:4.1f}% | DD={k['dd']:5.2f}R | "
        f"Rej={r['n']:3d} (SL={res['saved_sl']:3d}/W={res['clipped_win']:3d}, RejExp={r['exp']:+.3f}R) | "
        f"H1_Rej={res['h1_rej']['net_r']:+6.2f}R H2_Rej={res['h2_rej']['net_r']:+6.2f}R"
    )


def main() -> int:
    trades_raw: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str, str]] = set()
    loaded_files: list[str] = []
    candidate_paths: list[Path] = []
    prev_p = ROOT / "scratch" / "bt_preview" / "run_preview.json"
    if prev_p.exists():
        candidate_paths.append(prev_p)
    dec_dir = ROOT / "scratch" / "bt_dec21_31"
    if dec_dir.exists():
        ms = sorted(dec_dir.glob("run_*.json"), key=lambda p: p.stat().st_mtime)
        if ms:
            candidate_paths.append(ms[-1])
    if not candidate_paths:
        print("No manifests found.")
        return 1
    for p in candidate_paths:
        d = json.loads(p.read_text(encoding="utf-8"))
        for t in (d.get("trades") or []):
            k = (str(t.get("symbol")), str(t.get("flow_id")), str(t.get("entry_utc")))
            if k not in seen_keys:
                seen_keys.add(k)
                trades_raw.append(t)
        loaded_files.append(p.name)
    if not trades_raw:
        print("No trades loaded from baseline manifests.")
        return 1
    seed = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
    fs = seed.get("flows", seed)
    flow_kinds = {k.upper(): str(v.get("poi_kind") or "") for k, v in fs.items()} if isinstance(fs, dict) else {}

    print(f"Loaded {len(loaded_files)} manifests: {', '.join(loaded_files)} | total_trades={len(trades_raw)}")
    trades = enrich_trades_with_tick_spread(trades_raw, flow_kinds)
    base = eval_filter("0. BASELINE (Current)", trades, lambda t: 1.0)
    base_net = base["kept"]["net_r"]
    print("\n=== TẦNG 1: HOLIDAY RED BLACKOUT ===")
    print_row(base, base_net)
    t1_no_btc = eval_filter(
        "T1a: USD or >=2 banks (no BTC)",
        trades,
        lambda t: 0.0 if is_red_holiday_for_symbol(t["symbol"], t["_date"], include_btc=False) else 1.0,
    )
    t1_with_btc = eval_filter(
        "T1b: USD or >=2 banks (+BTC)",
        trades,
        lambda t: 0.0 if is_red_holiday_for_symbol(t["symbol"], t["_date"], include_btc=True) else 1.0,
    )
    t1_multi = eval_filter(
        "T1c: >=2 banks only (no BTC)",
        trades,
        lambda t: 0.0 if is_multi_bank_holiday_for_symbol(t["symbol"], t["_date"], include_btc=False) else 1.0,
    )
    t1_multi_btc = eval_filter(
        "T1d: >=2 banks only (+BTC)",
        trades,
        lambda t: 0.0 if is_multi_bank_holiday_for_symbol(t["symbol"], t["_date"], include_btc=True) else 1.0,
    )
    t1_freeze = eval_filter(
        "T1e: Major Freeze Dates (no BTC)",
        trades,
        lambda t: 0.0 if is_major_freeze_for_symbol(t["symbol"], t["_date"], include_btc=False) else 1.0,
    )
    t1_freeze_btc = eval_filter(
        "T1f: Major Freeze Dates (+BTC)",
        trades,
        lambda t: 0.0 if is_major_freeze_for_symbol(t["symbol"], t["_date"], include_btc=True) else 1.0,
    )
    print_row(t1_no_btc, base_net)
    print_row(t1_with_btc, base_net)
    print_row(t1_multi, base_net)
    print_row(t1_multi_btc, base_net)
    print_row(t1_freeze, base_net)
    print_row(t1_freeze_btc, base_net)

    print("\n=== CHI TIẾT TUẦN LỄ NOEL & GIAO THỪA (2026-12-24 .. 2026-12-31) ===")
    xmas = [t for t in trades if t["_date"] >= "2026-12-24" and t["outcome"] != "OPEN"]
    xm = calc_metrics(xmas)
    print(f"  ALL 24-31/12: n={xm['n']} Net={xm['net_r']:+.2f}R WR={xm['wr']:.1f}% PF={xm['pf']:.2f} Exp={xm['exp']:+.3f}R")
    for dt_s in sorted({t["_date"] for t in xmas}):
        sub = [t for t in xmas if t["_date"] == dt_s]
        m = calc_metrics(sub)
        ccys = sorted(holiday_ccys_on_date(dt_s))
        print(f"    {dt_s} (hol={ccys}): n={m['n']:2d} Net={m['net_r']:+6.2f}R WR={m['wr']:4.1f}% PF={m['pf']:.2f}")

    print("\n=== TẦNG 2: MAX SPREAD GATE (PLATEAU SCAN: SPREAD / SL) ===")
    for cap in (0.06, 0.08, 0.10, 0.12, 0.15, 0.18, 0.20, 0.25, 0.30):
        res = eval_filter(
            f"T2_sl: spread/SL <= {cap:.2f}",
            trades,
            lambda t, c=cap: 0.0 if t["_spread_to_sl"] > c else 1.0,
        )
        print_row(res, base_net)

    print("\n=== TẦNG 2: MAX SPREAD GATE (PLATEAU SCAN: SPREAD / MEDIAN) ===")
    for mult in (2.0, 2.5, 3.0, 3.5, 4.0, 5.0, 6.0):
        res = eval_filter(
            f"T2_mult: spread/p50 <= {mult:.1f}x",
            trades,
            lambda t, m=mult: 0.0 if t["_spread_mult"] > m else 1.0,
        )
        print_row(res, base_net)

    print("\n=== TẦNG 2: KẾT HỢP (SPREAD/SL OR SPREAD/MEDIAN) ===")
    for cap, mult in ((0.12, 3.0), (0.15, 3.0), (0.15, 3.5), (0.15, 4.0), (0.18, 3.5), (0.20, 4.0)):
        res = eval_filter(
            f"T2_comb: sl<={cap:.2f} & p50<={mult:.1f}x",
            trades,
            lambda t, c=cap, m=mult: 0.0 if (t["_spread_to_sl"] > c or t["_spread_mult"] > m) else 1.0,
        )
        print_row(res, base_net)

    print("\n=== TẦNG 3: YELLOW THIN-LIQUIDITY HOLIDAY (1 NHTW NGOÀI USD) ===")
    t3_brk = eval_filter(
        "T3a: Yellow block Breakout/Trend",
        trades,
        lambda t: 0.0 if (is_yellow_holiday_for_symbol(t["symbol"], t["_date"]) and t["_poi_kind"] in BREAKOUT_TREND_KINDS) else 1.0,
    )
    t3_half = eval_filter(
        "T3b: Yellow 0.5x risk all",
        trades,
        lambda t: 0.5 if is_yellow_holiday_for_symbol(t["symbol"], t["_date"]) else 1.0,
    )
    t3_all = eval_filter(
        "T3c: Yellow block all on ccy",
        trades,
        lambda t: 0.0 if is_yellow_holiday_for_symbol(t["symbol"], t["_date"]) else 1.0,
    )
    print_row(t3_brk, base_net)
    print_row(t3_half, base_net)
    print_row(t3_all, base_net)

    print("\n=== MARGINAL VALUE STACK (T1 -> +T2 -> +T3) ===")
    s1 = t1_no_btc
    s12 = eval_filter(
        "Stack: T1 + T2(sl<=0.15,p50<=3.5x)",
        trades,
        lambda t: 0.0
        if (
            is_red_holiday_for_symbol(t["symbol"], t["_date"], include_btc=False)
            or t["_spread_to_sl"] > 0.15
            or t["_spread_mult"] > 3.5
        )
        else 1.0,
    )
    s123 = eval_filter(
        "Stack: T1 + T2 + T3a(Brk block)",
        trades,
        lambda t: 0.0
        if (
            is_red_holiday_for_symbol(t["symbol"], t["_date"], include_btc=False)
            or t["_spread_to_sl"] > 0.15
            or t["_spread_mult"] > 3.5
            or (is_yellow_holiday_for_symbol(t["symbol"], t["_date"]) and t["_poi_kind"] in BREAKOUT_TREND_KINDS)
        )
        else 1.0,
    )
    print_row(base, base_net)
    print_row(s1, base_net)
    print_row(s12, base_net)
    print_row(s123, base_net)

    print("\n=== BREAKDOWN THEO SYMBOL CHO TẦNG 1 (RED HOLIDAY) ===")
    for sym in sorted({t["symbol"] for t in trades}):
        sub = [t for t in trades if t["symbol"] == sym and is_red_holiday_for_symbol(t["symbol"], t["_date"], include_btc=True) and t["outcome"] != "OPEN"]
        if sub:
            m = calc_metrics(sub)
            print(f"  {sym:8s}: n={m['n']:3d}, Net={m['net_r']:+6.2f}R, WR={m['wr']:4.1f}%, PF={m['pf']:.2f}, Exp={m['exp']:+.3f}R")

    print("\n=== BREAKDOWN THEO SYMBOL CHO TẦNG 2 (spread/SL > 0.15 OR spread/p50 > 3.5x) ===")
    for sym in sorted({t["symbol"] for t in trades}):
        sub = [t for t in trades if t["symbol"] == sym and (t["_spread_to_sl"] > 0.15 or t["_spread_mult"] > 3.5) and t["outcome"] != "OPEN"]
        if sub:
            m = calc_metrics(sub)
            print(f"  {sym:8s}: n={m['n']:3d}, Net={m['net_r']:+6.2f}R, WR={m['wr']:4.1f}%, PF={m['pf']:.2f}, Exp={m['exp']:+.3f}R")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
