import glob
import os
import sqlite3
from datetime import datetime, timezone

now = datetime.now(timezone.utc)
dbs = sorted(glob.glob("data/*.sqlite3"))
open_rows = []
recent_closed = []

def msc_to_dt(msc):
    if not msc:
        return None
    try:
        return datetime.fromtimestamp(float(msc) / 1000.0, tz=timezone.utc)
    except Exception:
        return None

for db in dbs:
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    tbls = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
    owners = {}
    if "paper_position_owners" in tbls:
        for r in conn.execute("SELECT position_id, origin FROM paper_position_owners").fetchall():
            owners[str(r["position_id"])] = r["origin"]
    if "open_positions" in tbls:
        for o in conn.execute("SELECT * FROM open_positions").fetchall():
            d = dict(o)
            dt = msc_to_dt(d.get("opened_at_msc"))
            age_h = (now - dt).total_seconds() / 3600.0 if dt else -1
            org = owners.get(str(d.get("position_id")), "?")
            open_rows.append((os.path.basename(db), org, d.get("symbol"), d.get("side"), dt.strftime("%Y-%m-%d %H:%M") if dt else "?", round(age_h, 1), d.get("entry_price"), d.get("stop_loss"), d.get("take_profit")))
    if "closed_trades" in tbls:
        for c in conn.execute("SELECT * FROM closed_trades ORDER BY closed_at_msc DESC LIMIT 50").fetchall():
            d = dict(c)
            t_in = msc_to_dt(d.get("opened_at_msc"))
            t_out = msc_to_dt(d.get("closed_at_msc"))
            if t_out and (now - t_out).days <= 14:
                dur_h = (t_out - t_in).total_seconds() / 3600.0 if (t_in and t_out) else -1
                org = owners.get(str(d.get("position_id")), "?")
                recent_closed.append((t_out.isoformat(), os.path.basename(db), org, d.get("symbol"), d.get("side"), round(dur_h, 1), d.get("reason"), d.get("realized_pnl")))
    conn.close()

print(f"=== OPEN POSITIONS ({len(open_rows)}) ===")
for r in open_rows:
    print(f"  {r[0]} | {r[1]} | {r[2]} {r[3]} | opened={r[4]} UTC ({r[5]}h ago) | entry={r[6]} sl={r[7]} tp={r[8]}")

recent_closed.sort(reverse=True)
print(f"\n=== CLOSED LAST 14 DAYS ({len(recent_closed)}) ===")
sl_cnt = 0
tp_cnt = 0
be_cnt = 0
durs = []
sl_durs = []
win_durs = []
by_origin = {}
for r in recent_closed:
    reason = str(r[6] or "")
    pnl = float(r[7]) if r[7] is not None else 0.0
    is_sl = pnl < -0.5
    is_win = pnl > 0.5
    if is_sl:
        sl_cnt += 1
        if r[5] >= 0:
            sl_durs.append(r[5])
    elif is_win:
        tp_cnt += 1
        if r[5] >= 0:
            win_durs.append(r[5])
    else:
        be_cnt += 1
    if r[5] >= 0:
        durs.append(r[5])
    org = str(r[2] or "?")
    st = by_origin.setdefault(org, {"n": 0, "sl": 0, "win": 0, "be": 0, "pnl": 0.0, "durs": []})
    st["n"] += 1
    st["sl"] += 1 if is_sl else 0
    st["win"] += 1 if is_win else 0
    st["be"] += 1 if (not is_sl and not is_win) else 0
    st["pnl"] += pnl
    if r[5] >= 0:
        st["durs"].append(r[5])
    print(f"  {r[0][:19]} | {r[1]:30s} | {r[2]:10s} | {r[3]:8s} {r[4]:4s} | dur={r[5]:5.1f}h | {str(r[6]):16s} | pnl={pnl:+7.2f}")

if recent_closed:
    avg_dur = sum(durs) / len(durs) if durs else 0
    med_dur = sorted(durs)[len(durs)//2] if durs else 0
    avg_sl_dur = sum(sl_durs) / len(sl_durs) if sl_durs else 0
    avg_win_dur = sum(win_durs) / len(win_durs) if win_durs else 0
    print(f"\nSUMMARY 14D: total={len(recent_closed)} | SL/Loss={sl_cnt} ({sl_cnt/len(recent_closed)*100:.1f}%) | Win={tp_cnt} ({tp_cnt/len(recent_closed)*100:.1f}%) | BE/Other={be_cnt} | avg_dur={avg_dur:.1f}h | med_dur={med_dur:.1f}h | avg_sl_dur={avg_sl_dur:.1f}h | avg_win_dur={avg_win_dur:.1f}h")
    print("\n=== BY ORIGIN (14D) ===")
    for org, st in sorted(by_origin.items()):
        ad = sum(st["durs"])/len(st["durs"]) if st["durs"] else 0
        print(f"  {org:12s}: n={st['n']:2d} | Win={st['win']:2d} SL={st['sl']:2d} BE={st['be']:2d} | SL%={st['sl']/st['n']*100:5.1f}% | PnL={st['pnl']:+8.2f} | avg_dur={ad:5.1f}h")
