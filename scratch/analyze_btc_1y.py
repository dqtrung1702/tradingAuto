import json
from pathlib import Path
from zoneinfo import ZoneInfo
import pandas as pd

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

manifest_path = Path("scratch/btc_1y_backtest/run_20261219T135149Z_1060ef69.json")
data = json.loads(manifest_path.read_text(encoding="utf-8"))

trades = pd.DataFrame(data["trades"])
trades["entry_dt_vn"] = pd.to_datetime(trades["entry_utc"], format="ISO8601").dt.tz_convert(VN_TZ)
trades["exit_dt_vn"] = pd.to_datetime(trades["exit_utc"], format="ISO8601").dt.tz_convert(VN_TZ)
trades["month"] = trades["entry_dt_vn"].dt.strftime("%Y-%m")
trades["exit_month"] = trades["exit_dt_vn"].dt.strftime("%Y-%m")

d1 = pd.read_parquet("data/ohlcv/1d/BTCUSDC/data.parquet")
d1["dt_vn"] = pd.to_datetime(d1["datetime"]).dt.tz_convert(VN_TZ)
d1 = d1[d1["dt_vn"] >= "2025-12-19"].copy()
d1["month"] = d1["dt_vn"].dt.strftime("%Y-%m")

print("=== 1. BTC PRICE BY MONTH (VN TIME) ===")
m_price = d1.groupby("month").agg(
    open=("open", "first"),
    high=("high", "max"),
    low=("low", "min"),
    close=("close", "last"),
    days=("close", "count"),
)
m_price["chg_pct"] = (m_price["close"] - m_price["open"]) / m_price["open"] * 100.0
m_price["range_pct"] = (m_price["high"] - m_price["low"]) / m_price["low"] * 100.0
for m, r in m_price.iterrows():
    print(f"{m}: O={r['open']:.0f} H={r['high']:.0f} L={r['low']:.0f} C={r['close']:.0f} | Chg={r['chg_pct']:+.1f}% | Range={r['range_pct']:.1f}% ({int(r['days'])}d)")

closed = trades[trades["outcome"] != "OPEN"].copy()

def calc_stats(df):
    if df.empty:
        return {"n": 0, "win": 0, "wr": 0.0, "pf": 0.0, "net_r": 0.0, "max_dd_r": 0.0}
    n = len(df)
    wins = df[df["r_mult"] > 0]
    losses = df[df["r_mult"] < 0]
    gross_win = wins["r_mult"].sum()
    gross_loss = abs(losses["r_mult"].sum())
    pf = gross_win / gross_loss if gross_loss > 0 else (99.9 if gross_win > 0 else 0.0)
    wr = len(df[df["outcome"].isin(["TP", "TRAIL"])]) / n * 100.0
    net_r = df["r_mult"].sum()
    eq = df.sort_values("exit_dt_vn")["r_mult"].cumsum()
    peak = eq.cummax()
    dd = peak - eq
    max_dd_r = dd.max() if not dd.empty else 0.0
    return {"n": n, "wr": wr, "pf": pf, "net_r": net_r, "max_dd_r": max_dd_r, "tp": int((df["outcome"] == "TP").sum()), "tr": int((df["outcome"] == "TRAIL").sum()), "be": int((df["outcome"] == "BE").sum()), "sl": int((df["outcome"] == "SL").sum())}

print("\n=== 2. FLOW SUMMARY (CLOSED TRADES) ===")
for fid in sorted(closed["flow_id"].unique()):
    sub = closed[closed["flow_id"] == fid]
    st = calc_stats(sub)
    b_st = calc_stats(sub[sub["side"] == "buy"])
    s_st = calc_stats(sub[sub["side"] == "sell"])
    print(f"{fid}: n={st['n']:3d} ({st['tp']:2d}TP/{st['tr']:3d}TR/{st['be']:2d}BE/{st['sl']:3d}SL) | WR={st['wr']:5.1f}% PF={st['pf']:4.2f} DD={st['max_dd_r']:5.2f}R Net={st['net_r']:+6.2f}R | BUY({b_st['n']:3d})={b_st['net_r']:+6.2f}R | SELL({s_st['n']:3d})={s_st['net_r']:+6.2f}R")

print("\n=== 3. MONTHLY PERFORMANCE (BY ENTRY MONTH VN) ===")
flows = sorted(closed["flow_id"].unique())
for m in sorted(closed["month"].unique()):
    sub = closed[closed["month"] == m]
    st = calc_stats(sub)
    f_str = " ".join(f"{f}:{sub[sub['flow_id']==f]['r_mult'].sum():+.1f}" for f in flows)
    print(f"{m}: n={st['n']:3d} | WR={st['wr']:5.1f}% PF={st['pf']:4.2f} DD={st['max_dd_r']:5.2f}R Net={st['net_r']:+6.2f}R | {f_str}")

print("\n=== 4. REALIZED EQUITY CURVE & MAX DD TRACE (2% COMPOUNDED) ===")
closed_sorted = closed.sort_values("exit_dt_vn").reset_index(drop=True)
eq = 4000.0
peak_eq = 4000.0
peak_idx = -1
max_dd_pct = 0.0
max_dd_info = {}
eq_list = []
for i, row in closed_sorted.iterrows():
    eq = eq * (1.0 + 0.02 * row["r_mult"])
    eq_list.append(eq)
    if eq > peak_eq:
        peak_eq = eq
        peak_idx = i
    dd_pct = (peak_eq - eq) / peak_eq * 100.0
    if dd_pct > max_dd_pct:
        max_dd_pct = dd_pct
        max_dd_info = {
            "peak_eq": peak_eq,
            "peak_time": str(closed_sorted.loc[peak_idx, "exit_dt_vn"]) if peak_idx >= 0 else "start",
            "trough_eq": eq,
            "trough_time": str(row["exit_dt_vn"]),
            "dd_pct": dd_pct,
            "peak_idx": peak_idx,
            "trough_idx": i,
        }

closed_sorted["eq_after"] = eq_list
print("Final realized equity:", round(eq, 2))
print("Max DD info:", max_dd_info)

if max_dd_info:
    dd_slice = closed_sorted.iloc[max_dd_info["peak_idx"] + 1 : max_dd_info["trough_idx"] + 1]
    print(f"DD Slice trades: {len(dd_slice)} | Net R in slice: {dd_slice['r_mult'].sum():+.2f}R")
    print("DD Slice by flow:")
    for fid, g in dd_slice.groupby("flow_id"):
        print(f"  {fid}: n={len(g)}, Net={g['r_mult'].sum():+.2f}R, SL={(g['outcome']=='SL').sum()}")
    print("DD Slice by month:")
    for m, g in dd_slice.groupby("exit_month"):
        print(f"  {m}: n={len(g)}, Net={g['r_mult'].sum():+.2f}R")

print("\n=== 5. TOP 5 DRAWDOWN PERIODS (IN R, CHRONOLOGICAL EXIT) ===")
closed_sorted["cum_r"] = closed_sorted["r_mult"].cumsum()
closed_sorted["peak_r"] = closed_sorted["cum_r"].cummax()
closed_sorted["dd_r"] = closed_sorted["peak_r"] - closed_sorted["cum_r"]
closed_sorted["is_new_peak"] = closed_sorted["cum_r"] >= closed_sorted["peak_r"]
closed_sorted["dd_group"] = closed_sorted["is_new_peak"].cumsum()
dd_groups = closed_sorted.groupby("dd_group").agg(
    start=("exit_dt_vn", "first"),
    trough_idx=("dd_r", "idxmax"),
    max_dd_r=("dd_r", "max"),
    n=("r_mult", "count"),
)
dd_groups = dd_groups[dd_groups["max_dd_r"] > 0].sort_values("max_dd_r", ascending=False).head(5)
for _, r in dd_groups.iterrows():
    t_row = closed_sorted.loc[int(r["trough_idx"])]
    print(f"DD={r['max_dd_r']:.2f}R | From {r['start'].strftime('%Y-%m-%d')} to trough {t_row['exit_dt_vn'].strftime('%Y-%m-%d')} (cum_R={t_row['cum_r']:+.2f}R)")
