import sys
sys.path.insert(0, ".")
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from types import SimpleNamespace
import json
import pandas as pd
from app.ohlcv_store import ParquetOHLCVStore
from app import liquidity_context
import scripts.backtest_live_parity as bt


def _run_one(task):
    label, ob_room, max_fvg_age = task
    with open("configs/flows_seed.json", encoding="utf-8") as f:
        seed = json.load(f)
    flows = seed["flows"] if isinstance(seed, dict) and "flows" in seed else list(seed.values())
    x11 = SimpleNamespace(**next(c for c in flows if c["flow_id"] == "X11"))
    st = ParquetOHLCVStore("data/ohlcv")
    frames = {}
    for tf in ("5min", "15min", "1h", "4h", "1d"):
        df = st.load_frame(tf, "XAUUSDc")
        if df is not None and not df.empty:
            frames[tf] = df.sort_values("datetime").reset_index(drop=True)
    start_utc = pd.Timestamp("2026-01-01T00:00:00Z")
    stream = bt.SymbolPriceStream("XAUUSDc", frames, start_utc, Path("data/parquet_ticks"))
    news_wins = bt._merge_archived_news_windows("XAUUSDc", bt._precompute_news_windows_msc("XAUUSDc"))
    base_ov = {
        "sl_min_dist": x11.sl_min_dist,
        "sl_max_dist": x11.sl_max_dist,
        "max_sl_atr": x11.max_sl_atr,
        "max_sl_chase_atr": x11.max_sl_chase_atr,
        "tp_floor_override": x11.tp_floor,
        "tp_ceiling_override": x11.tp_ceiling,
        "tp_mode": x11.tp_mode,
        "poi_kind": x11.poi_kind,
        "eqh_tolerance_atr": float(x11.eqh_tolerance_atr),
        "dol_params": liquidity_context.TieredDOLParams(
            min_effective_rr=float(x11.min_effective_rr),
            max_dol_rr_cap=float(x11.max_dol_rr_cap),
            outward_extra_rr=float(x11.outward_extra_rr),
            dol_front_run_atr=float(x11.dol_front_run_atr),
            wall_front_pad_atr=float(x11.wall_front_pad_atr),
            inward_min_score=float(x11.inward_min_score),
            outward_min_score=float(x11.outward_min_score),
            hard_wall_min_rr=float(x11.hard_wall_min_rr),
            block_on_4h_ob_wall=bool(x11.block_on_4h_ob_wall),
        ),
    }
    base_ov = bt._ensure_dol_htf_overrides(frames, base_ov)
    orig_find_sb = bt.find_silver_bullet_zones
    if max_fvg_age is not None:
        def _wrapped(trigger_frame, setup_frame, side, **kwargs):
            zones, kz, day_id = orig_find_sb(trigger_frame, setup_frame, side, **kwargs)
            if not zones:
                return zones, kz, day_id
            last_open = pd.to_datetime(trigger_frame["datetime"].iloc[-1], utc=True)
            td = kwargs.get("trigger_delta") or pd.Timedelta("5min")
            sec = max(1.0, td.total_seconds())
            kept = [
                z for z in zones
                if (last_open - pd.to_datetime(z.formed_at, utc=True)).total_seconds() / sec <= float(max_fvg_age) + 1e-6
            ]
            return kept, kz, day_id
        bt.find_silver_bullet_zones = _wrapped
    try:
        tx = bt.backtest_silver_bullet_flow(
            "XAUUSDc", "X11", "5min", "1h", "4h",
            frames, stream, news_wins, start_utc,
            swing_left=x11.swing_left,
            disp_mult=x11.displacement_mult,
            buf_mult=x11.buffer_atr_mult,
            primary_rr=x11.primary_rr,
            max_chase=x11.max_chase_atr,
            max_mss_body=x11.max_mss_body_atr,
            london_ny_only=x11.london_ny_only,
            align_setup=x11.align_setup_bias,
            min_opposing_htf_ob_room_r=ob_room,
            live_cent_mode=True,
            sl_tp_overrides=base_ov,
        )
    finally:
        bt.find_silver_bullet_zones = orig_find_sb
    closed = [t for t in tx if t.outcome != "OPEN"]
    return label, [
        (pd.to_datetime(t.entry_utc, utc=True).isoformat(), t.side, t.outcome, float(t.r_mult), bool(t.tick_exact))
        for t in closed
    ]


def summarize(label, rows, base_map, base_net):
    n = len(rows)
    net = sum(r[3] for r in rows)
    w = sum(r[3] for r in rows if r[3] > 0)
    l = abs(sum(r[3] for r in rows if r[3] < 0))
    pf = w / l if l > 0 else 99.0
    wr = sum(1 for r in rows if r[3] > 0) / n * 100.0 if n else 0.0
    eq = pk = dd = 0.0
    for r in rows:
        eq += r[3]
        pk = max(pk, eq)
        dd = max(dd, pk - eq)
    h1 = sum(r[3] for r in rows if r[0] < "2026-07-01")
    h2 = sum(r[3] for r in rows if r[0] >= "2026-07-01")
    aug15 = sum(r[3] for r in rows if r[0] >= "2026-08-15")
    cur_keys = {(r[0], r[1]) for r in rows}
    rej = [v for k, v in base_map.items() if k not in cur_keys]
    added = [r for r in rows if (r[0], r[1]) not in base_map]
    saved_sl = sum(1 for r in rej if r[3] < 0)
    clip_win = sum(1 for r in rej if r[3] > 0)
    rej_exp = sum(r[3] for r in rej) / len(rej) if rej else 0.0
    sl_tail = 0
    for r in reversed(rows):
        if r[2] == "SL":
            sl_tail += 1
        else:
            break
    print(
        f"{label:14s} | n={n:2d} Net={net:+6.2f}R (d={net-base_net:+5.2f}R) "
        f"PF={pf:4.2f} WR={wr:4.1f}% DD={dd:4.2f}R | "
        f"H1={h1:+5.2f} H2={h2:+5.2f} Aug15={aug15:+5.2f} | "
        f"Rej={len(rej):2d}(SL={saved_sl}/W={clip_win} Exp={rej_exp:+.2f}) Add={len(added)} TailSL={sl_tail}",
        flush=True,
    )


if __name__ == "__main__":
    tasks = [
        ("BASELINE", None, None),
        ("ob_room=0.55", 0.55, None),
        ("ob_room=0.65", 0.65, None),
        ("ob_room=0.75", 0.75, None),
        ("ob_room=0.85", 0.85, None),
        ("fvg_age<=4", None, 4),
        ("fvg_age<=5", None, 5),
        ("fvg_age<=6", None, 6),
        ("fvg_age<=7", None, 7),
    ]
    results = {}
    with ProcessPoolExecutor(max_workers=4) as ex:
        for lbl, rows in ex.map(_run_one, tasks):
            results[lbl] = rows
    base_rows = results["BASELINE"]
    base_map = {(r[0], r[1]): r for r in base_rows}
    base_net = sum(r[3] for r in base_rows)
    for lbl, _, _ in tasks:
        summarize(lbl, results[lbl], base_map, base_net)
