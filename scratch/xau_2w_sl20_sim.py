import glob
import json
import os
import numpy as np
import pandas as pd


def load_5m():
    files = sorted(glob.glob("data/ohlcv/5min/XAUUSDC/*.parquet"))
    dfs = [pd.read_parquet(f) for f in files[-3:]]
    df = pd.concat(dfs, ignore_index=True)
    ts_col = [c for c in df.columns if "time" in c.lower() or "ts" in c.lower() or "date" in c.lower()][0]
    df[ts_col] = pd.to_datetime(df[ts_col], utc=True)
    df = df.sort_values(ts_col).drop_duplicates(subset=[ts_col]).reset_index(drop=True)
    df = df.rename(columns={ts_col: "ts"})
    return df


def main():
    mpath = "scratch/autopsy_runs/run_20261231T112351Z_6f122be1.json"
    m = json.load(open(mpath, encoding="utf-8"))
    trades = m.get("trades", [])
    print(f"Manifest total trades (21d): {len(trades)}")
    if not trades:
        return
    print("Sample trade keys:", list(trades[0].keys()))

    df5 = load_5m()
    cutoff_14d = pd.Timestamp("2026-12-17T00:00:00Z")
    cutoff_7d = pd.Timestamp("2026-12-24T00:00:00Z")

    rows = []
    for t in trades:
        ts_val = t.get("entry_utc") or t.get("entry_time_utc") or t.get("opened_at_utc")
        ts = pd.to_datetime(ts_val, utc=True, errors="coerce")
        ep = float(t.get("entry") or t.get("entry_price") or 0.0)
        sl = float(t.get("sl") or t.get("initial_sl") or 0.0)
        tp = float(t.get("tp") or t.get("initial_tp") or 0.0)
        sl_dist = abs(ep - sl) if ep and sl else float(t.get("risk") or 0.0)
        tp_dist = abs(tp - ep) if ep and tp else 0.0
        r_val = float(t.get("r_mult") if t.get("r_mult") is not None else t.get("net_r", 0.0))
        rows.append(
            {
                "flow": t.get("flow_id") or t.get("flow"),
                "side": str(t.get("side", "")).lower(),
                "ts": ts,
                "ep": ep,
                "sl": sl,
                "tp": tp,
                "sl_dist": sl_dist,
                "tp_dist": tp_dist,
                "rr": tp_dist / sl_dist if sl_dist > 0 else 0.0,
                "outcome": t.get("outcome") or t.get("exit_reason"),
                "r": r_val,
                "note": t.get("note", ""),
                "lifecycle": t.get("lifecycle_note", ""),
            }
        )

    tdf = pd.DataFrame(rows).sort_values("ts").reset_index(drop=True)
    t14 = tdf[tdf["ts"] >= cutoff_14d].copy()
    t_w1 = t14[t14["ts"] < cutoff_7d]
    t_w2 = t14[t14["ts"] >= cutoff_7d]

    for label, sub in [("21d ALL", tdf), ("14d (17-31/12)", t14), ("Week 1 (17-23/12)", t_w1), ("Week 2 (24-31/12)", t_w2)]:
        wins = (sub["r"] > 0).sum()
        losses = (sub["r"] < 0).sum()
        gp = sub.loc[sub["r"] > 0, "r"].sum()
        gl = abs(sub.loc[sub["r"] < 0, "r"].sum())
        pf = gp / gl if gl > 0 else (99.0 if gp > 0 else 0.0)
        wr = wins / len(sub) * 100 if len(sub) else 0.0
        print(
            f"[{label}] n={len(sub)} W={wins} L={losses} WR={wr:.1f}% PF={pf:.2f} NetR={sub['r'].sum():+.2f}R "
            f"| SL_dist med={sub['sl_dist'].median():.2f} p25={sub['sl_dist'].quantile(0.25):.2f} p75={sub['sl_dist'].quantile(0.75):.2f} max={sub['sl_dist'].max():.2f}"
        )

    print("\n--- 14d BY FLOW ---")
    for fl, g in t14.groupby("flow"):
        w = (g["r"] > 0).sum()
        l = (g["r"] < 0).sum()
        print(
            f"  {fl:3s}: n={len(g):2d} W={w:2d} L={l:2d} NetR={g['r'].sum():+6.2f}R "
            f"SL_med={g['sl_dist'].median():5.2f} (min={g['sl_dist'].min():.1f}, max={g['sl_dist'].max():.1f})"
        )

    print("\n--- 14d BY SIDE ---")
    for sd, g in t14.groupby("side"):
        w = (g["r"] > 0).sum()
        l = (g["r"] < 0).sum()
        print(f"  {sd:4s}: n={len(g):2d} W={w:2d} L={l:2d} WR={w/len(g)*100:5.1f}% NetR={g['r'].sum():+6.2f}R")

    print("\n--- 14d COUNTERFACTUAL: WHAT IF SL = 20.0 USD (WITH SAME RR=1.6, BE=1.2R=+24, TP=1.6R=+32)? ---")
    sim_orig_r = 0.0
    sim_sl20_r = 0.0
    saved_sl_to_win = 0
    still_sl_at_20 = 0
    clipped_win_to_loss_or_be = 0
    win_still_win = 0
    sl_exceed_stats = []

    for _, row in t14.iterrows():
        ep = row["ep"]
        side = row["side"]
        ts = row["ts"]
        rr = row["rr"] if row["rr"] > 0.5 else 1.6
        sim_orig_r += row["r"]

        fwd = df5[(df5["ts"] > ts) & (df5["ts"] <= ts + pd.Timedelta(hours=24))]
        if fwd.empty:
            continue

        sl20 = ep - 20.0 if side == "buy" else ep + 20.0
        be20_trig = ep + 20.0 * 1.2 if side == "buy" else ep - 20.0 * 1.2
        tp20 = ep + 20.0 * rr if side == "buy" else ep - 20.0 * rr

        be_armed = False
        res20 = 0.0
        outcome20 = "TIMEOUT"
        max_adv = 0.0
        max_fav = 0.0
        for _, bar in fwd.iterrows():
            hi = float(bar["high"])
            lo = float(bar["low"])
            if side == "buy":
                adv = ep - lo
                fav = hi - ep
                if adv > max_adv:
                    max_adv = adv
                if fav > max_fav:
                    max_fav = fav
                curr_sl = ep + 0.6 if be_armed else sl20
                if lo <= curr_sl:
                    res20 = 0.03 if be_armed else -1.0
                    outcome20 = "BE" if be_armed else "SL"
                    break
                if hi >= tp20:
                    res20 = rr
                    outcome20 = "TP"
                    break
                if not be_armed and hi >= be20_trig:
                    be_armed = True
            else:
                adv = hi - ep
                fav = ep - lo
                if adv > max_adv:
                    max_adv = adv
                if fav > max_fav:
                    max_fav = fav
                curr_sl = ep - 0.6 if be_armed else sl20
                if hi >= curr_sl:
                    res20 = 0.03 if be_armed else -1.0
                    outcome20 = "BE" if be_armed else "SL"
                    break
                if lo <= tp20:
                    res20 = rr
                    outcome20 = "TP"
                    break
                if not be_armed and lo <= be20_trig:
                    be_armed = True
        if outcome20 == "TIMEOUT":
            last_c = float(fwd.iloc[-1]["close"])
            res20 = (last_c - ep) / 20.0 if side == "buy" else (ep - last_c) / 20.0

        sim_sl20_r += res20
        if row["r"] < 0:
            sl_exceed_stats.append((row["flow"], str(ts)[:16], side, row["sl_dist"], max_adv, max_fav, outcome20, res20))
            if res20 > 0.2:
                saved_sl_to_win += 1
            elif res20 < -0.5:
                still_sl_at_20 += 1
        elif row["r"] > 0:
            if res20 > 0.2:
                win_still_win += 1
            else:
                clipped_win_to_loss_or_be += 1

    print(f"14d Original NetR (Tick Parity): {sim_orig_r:+.2f}R")
    print(f"14d Fixed SL=20.0 Sim NetR     : {sim_sl20_r:+.2f}R (Delta = {sim_sl20_r - sim_orig_r:+.2f}R)")
    print(
        f"  Orig Losses ({len(sl_exceed_stats)}): saved to TP={saved_sl_to_win}, still SL at 20={still_sl_at_20}, BE/other={len(sl_exceed_stats)-saved_sl_to_win-still_sl_at_20}"
    )
    print(f"  Orig Wins: still Win={win_still_win}, degraded to BE/SL/Timeout={clipped_win_to_loss_or_be}")
    print("\n  Detail of 14d Losing Trades (Orig SL dist vs 24h Max Adverse vs Max Favorable):")
    for x in sl_exceed_stats:
        print(f"    {x[0]:3s} {x[1]} {x[2]:4s} | orig_SL={x[3]:5.2f} | max_adv={x[4]:5.2f} | max_fav={x[5]:5.2f} | @SL20 -> {x[6]} ({x[7]:+.2f}R)")

    apath = "scratch/xau_2w_autopsy.json"
    if os.path.exists(apath):
        au = json.load(open(apath, encoding="utf-8"))
        print("\n=== AUTOPSY JSON SUMMARY (21d) ===")
        print("Overall:", json.dumps(au.get("overall", {}), ensure_ascii=False))
        print("SL Pathology:", json.dumps(au.get("sl_pathology", au.get("pathology", {})), ensure_ascii=False))
        print("By Session:", json.dumps(au.get("by_session", {}), ensure_ascii=False))
        print("By Side:", json.dumps(au.get("by_side", {}), ensure_ascii=False))
        ah = au.get("anti_hunt", {})
        if ah:
            print("Anti-Hunt flags:", json.dumps(ah.get("flag_rates_pct", {}), ensure_ascii=False))


if __name__ == "__main__":
    main()
