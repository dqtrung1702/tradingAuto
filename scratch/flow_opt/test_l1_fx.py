import dataclasses
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import backtest_live_parity as bt
from app.config import get_settings
from app.configs.symbol_profiles import SYMBOL_STRATEGY_PROFILES, get_symbol_profile
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore


def load_sym(sym: str, start_utc: pd.Timestamp):
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tstore = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    pdir = ROOT / settings.parquet_dir
    frames = {}
    for tf in ("1min", "5min", "15min", "30min", "1h", "2h", "4h", "1d"):
        a = store.load_frame(tf, sym)
        b = tstore.load_frame(tf, sym)
        parts = [x.assign(datetime=pd.to_datetime(x["datetime"], utc=True)) for x in (b, a) if not x.empty]
        frames[tf] = (
            pd.concat(parts, ignore_index=True).drop_duplicates("datetime", keep="last").sort_values("datetime").reset_index(drop=True)
            if parts else pd.DataFrame()
        )
    stream = bt.SymbolPriceStream(sym, frames, start_utc, pdir)
    bt._merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "30min", "1h", "2h", "4h"})
    for tf in ("15min", "30min", "1h", "2h", "4h"):
        bt._ensure_tf_frame(frames, tf)
    news = bt._merge_archived_news_windows(sym, bt._precompute_news_windows_msc(sym))
    return frames, stream, news


def stats(trs):
    if not trs:
        return "n=0"
    r = [x.r_mult for x in trs if x.outcome != "OPEN"]
    n = len(r)
    net = sum(r)
    gw = sum(x for x in r if x > 0)
    gl = abs(sum(x for x in r if x < 0))
    pf = gw / gl if gl > 1e-9 else 99.0
    wr = sum(1 for x in trs if x.outcome in ("TP", "TRAIL")) / max(1, n) * 100
    eq = pk = dd = 0.0
    for v in r:
        eq += v
        pk = max(pk, eq)
        dd = max(dd, pk - eq)
    mid = trs[0].entry_utc + (trs[-1].entry_utc - trs[0].entry_utc) / 2
    h1 = sum(x.r_mult for x in trs if x.entry_utc < mid)
    h2 = sum(x.r_mult for x in trs if x.entry_utc >= mid)
    tk = [x.r_mult for x in trs if x.tick_exact]
    return f"n={n:2d} Net={net:+6.2f}R PF={pf:4.2f} WR={wr:4.1f}% DD={dd:4.2f}R | H1={h1:+5.2f}R H2={h2:+5.2f}R | Tick(n={len(tk)})={sum(tk):+5.2f}R"


def main():
    start_utc = pd.Timestamp("2026-08-15 00:00:00+00:00")
    db = PaperStore(ROOT / "data" / "paper_trading.sqlite3")

    for sym, fid in (("USDJPYc", "J1"), ("GBPUSDc", "G1")):
        print(f"\n================ {sym} ({fid}) ================")
        prof = get_symbol_profile(sym)
        st = db.get_auto_state(sym) if db.has_symbol_auto_state(sym) else None
        frames, stream, news = load_sym(sym, start_utc)
        trig = (st.trigger_tf if (st and st.trigger_tf) else None) or prof.trigger_tf
        setup = (st.setup_tf if (st and st.setup_tf) else None) or prof.setup_tf
        macro = (st.macro_tf if (st and st.macro_tf) else None) or prof.macro_tf
        disp = float(st.displacement_mult) if st else prof.default_displacement_mult
        buf = float(st.buffer_atr_mult) if st else prof.default_buffer_atr_mult
        sw = int(st.swing_left) if st else prof.default_swing_left
        rr = float(st.primary_rr) if (st and st.primary_rr is not None) else float(prof.default_primary_rr)
        align = bool(st.l1_align_setup) if (st and st.l1_align_setup is not None) else bool(prof.l1_align_setup)
        lon_ny = bool(st.l1_london_ny_only) if (st and st.l1_london_ny_only is not None) else bool(prof.l1_london_ny_only)
        max_chase = float(st.max_chase_atr) if (st and st.max_chase_atr is not None) else float(prof.l1_default_max_chase_atr or bt.L1_MAX_CHASE_ATR)
        is_live = bool(st.l1_live_mode) if (st and st.l1_live_mode is not None) else bool(prof.l1_live_mode)
        ov = {
            "buffer_cap_atr": prof.l1_buffer_cap_atr,
            "sl_min_dist": getattr(st, "l1_sl_min_dist", None) or prof.l1_sl_min_dist,
            "sl_max_dist": getattr(st, "l1_sl_max_dist", None) or prof.l1_sl_max_dist,
            "max_sl_atr": getattr(st, "l1_max_sl_atr", None) or prof.l1_max_sl_atr,
            "max_sl_chase_atr": getattr(st, "l1_max_sl_chase_atr", None) or prof.l1_max_sl_chase_atr,
            "tp_floor_override": getattr(st, "l1_tp_floor", None) or prof.l1_tp_floor,
            "tp_ceiling_override": getattr(st, "l1_tp_ceiling", None) or prof.l1_tp_ceiling,
        }
        print(f"Active cfg: {trig}/{setup}/{macro} sw={sw} disp={disp} buf={buf} rr={rr} align={align} lon_ny={lon_ny} chase={max_chase} live={is_live}")
        for label, kw in [
            ("BASE", {}),
            ("cnt_e21=0.0", {"max_macro_e21_counter_atr": 0.0}),
            ("cnt_e21=0.15", {"max_macro_e21_counter_atr": 0.15}),
            ("cnt_e21=0.25", {"max_macro_e21_counter_atr": 0.25}),
            ("cnt_e21=0.50", {"max_macro_e21_counter_atr": 0.50}),
            ("align=True", {"align_setup": True}),
            ("lon_ny=True", {"london_ny_only": True}),
            ("align+cnt0.25", {"align_setup": True, "max_macro_e21_counter_atr": 0.25}),
            ("chase=2.0", {"max_chase": 2.0}),
            ("chase=1.5", {"max_chase": 1.5}),
            ("sw=3", {"swing_left": 3}),
            ("trig=15min", {"trig_tf": "15min"}),
        ]:
            t_tf = kw.get("trig_tf", trig)
            trs = bt.backtest_l1_v2_flow(
                sym, t_tf, setup, macro, frames, stream, news, start_utc,
                ob_only=True, composite_poi=False,
                swing_left=kw.get("swing_left", sw),
                disp_mult=disp, buf_mult=buf, primary_rr=rr,
                align_setup=kw.get("align_setup", align),
                london_ny_only=kw.get("london_ny_only", lon_ny),
                max_chase=kw.get("max_chase", max_chase),
                max_mss_body=bt.L1_MAX_MSS_BODY_ATR,
                max_macro_e21_counter_atr=kw.get("max_macro_e21_counter_atr", prof.l1_max_macro_e21_counter_atr),
                live_cent_mode=is_live, sl_tp_overrides=ov,
            )
            print(f"  {label:16s} -> {stats(trs)}")


if __name__ == "__main__":
    main()
