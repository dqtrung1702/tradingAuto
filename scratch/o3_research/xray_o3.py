from __future__ import annotations

import bisect
import json
import math
from pathlib import Path
import sys
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings
from app.experimental_flows import resolve_effective_flow_configs
from app.indicators import adx, atr, ema, rsi
from app.smc_strategy import (
    analyze_market_context,
    detect_poi_zones_by_kind,
    determine_structure_bias,
    find_unbroken_order_blocks,
)
import scripts.backtest_live_parity as blp
from tools.radartrading_ops.diagnostics import _compute_trade_excursion


def _min_ob_room_r(
    bar_close: pd.Timestamp,
    side: str,
    entry: float,
    risk: float,
    h1_df: pd.DataFrame,
    h1_cls: list[pd.Timestamp],
    h4_df: pd.DataFrame,
    h4_cls: list[pd.Timestamp],
) -> float:
    if risk <= 0:
        return 99.0
    opp_side = "buy" if side == "sell" else "sell"
    best_r = 99.0
    for df_ob, cls_ob in ((h1_df, h1_cls), (h4_df, h4_cls)):
        idx = bisect.bisect_right(cls_ob, bar_close)
        if idx < 25:
            continue
        sub = df_ob.iloc[max(0, idx - 61) : idx].reset_index(drop=True)
        for ob_z in find_unbroken_order_blocks(sub, opp_side, left=2):
            edge_px = float(ob_z.upper) if side == "sell" else float(ob_z.lower)
            dist_px = (entry - edge_px) if side == "sell" else (edge_px - entry)
            if dist_px > 0:
                best_r = min(best_r, dist_px / risk)
    return round(float(best_r), 3)


def main() -> int:
    settings = get_settings()
    cfgs = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    cfg = cfgs["O3"]
    sym = cfg.symbol
    start_all = pd.Timestamp("2025-08-01T00:00:00Z")
    all_tfs = ["1min", "3min", "5min", "15min", "30min", "1h", "2h", "4h", "1d"]
    frames = blp.load_merged_symbol_frames(
        sym,
        all_tfs,
        main_ohlcv_dir=ROOT / settings.ohlcv_dir,
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
    )
    stream = blp.SymbolPriceStream(sym, frames, start_all, ROOT / settings.parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "15min", "30min", "1h", "2h", "4h"})
    for tf in ("5min", "15min", "30min", "1h", "2h", "4h", "1d"):
        blp._ensure_tf_frame(frames, tf)

    manifests = sorted((ROOT / "scratch" / "o3_research" / "baseline_17m").glob("run_*.json"))
    mp = manifests[-1]
    payload = json.loads(mp.read_text(encoding="utf-8"))
    trades = [t for t in payload.get("trades", []) if t.get("flow_id") == "O3"]

    t_df = frames[cfg.trigger_tf].sort_values("datetime").reset_index(drop=True)
    s_df = frames[cfg.setup_tf].sort_values("datetime").reset_index(drop=True)
    m_df = frames[cfg.macro_tf].sort_values("datetime").reset_index(drop=True)
    d_df = frames["1d"].sort_values("datetime").reset_index(drop=True)

    t_dt = blp.TIMEFRAMES[cfg.trigger_tf]
    s_dt = blp.TIMEFRAMES[cfg.setup_tf]
    m_dt = blp.TIMEFRAMES[cfg.macro_tf]
    d_dt = blp.TIMEFRAMES["1d"]

    t_cls = (pd.to_datetime(t_df["datetime"], utc=True) + t_dt).tolist()
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    d_cls = (pd.to_datetime(d_df["datetime"], utc=True) + d_dt).tolist()

    t_atr = atr(t_df, 14).to_numpy(float)
    t_rsi = rsi(t_df["close"].astype(float), 14).to_numpy(float)
    s_atr = atr(s_df, 14).to_numpy(float)
    s_e21 = ema(s_df["close"].astype(float), 21).to_numpy(float)
    s_adx = adx(s_df, 14).to_numpy(float)
    m_atr = atr(m_df, 14).to_numpy(float)
    m_e21 = ema(m_df["close"].astype(float), 21).to_numpy(float)
    m_adx = adx(m_df, 14).to_numpy(float)
    d_e21 = ema(d_df["close"].astype(float), 21).to_numpy(float)
    d_adx = adx(d_df, 14).to_numpy(float)

    rows_out: list[dict[str, Any]] = []
    for tr in trades:
        bc = pd.Timestamp(tr["entry_utc"]).tz_convert("UTC")
        ex_utc = pd.Timestamp(tr["exit_utc"]).tz_convert("UTC")
        idx_t = bisect.bisect_right(t_cls, bc) - 1
        idx_s = bisect.bisect_right(s_cls, bc)
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_d = bisect.bisect_right(d_cls, bc)

        side = str(tr["side"]).lower()
        entry_px = float(tr["entry"])
        sl_px = float(tr["sl"])
        risk_px = float(tr["risk"])
        cur_t_atr = float(t_atr[idx_t])
        cur_s_atr = float(s_atr[idx_s - 1])
        cur_m_atr = float(m_atr[idx_m - 1])

        t_sub = t_df.iloc[max(0, idx_t - 119) : idx_t + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        m_ctx_sub = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)

        s_bias = determine_structure_bias(s_sub.tail(80).reset_index(drop=True), left=cfg.swing_left)
        m_bias_3 = determine_structure_bias(m_sub, left=3)
        d_bias = determine_structure_bias(d_df.iloc[max(0, idx_d - 80) : idx_d].reset_index(drop=True), left=2) if idx_d >= 12 else None

        zones = detect_poi_zones_by_kind(s_sub, side, "breaker_ob", left=cfg.swing_left)
        bar_open = pd.to_datetime(t_df.iloc[idx_t]["datetime"], utc=True)
        zone_ttl = s_dt * cfg.zone_ttl_bars
        valid = [
            z for z in zones
            if (pd.to_datetime(z.formed_at, utc=True) + s_dt) <= bar_open
            and (bar_open - (pd.to_datetime(z.formed_at, utc=True) + s_dt)) <= zone_ttl
        ]
        s_ts = pd.to_datetime(s_sub["datetime"], utc=True)
        s_cl = s_sub["close"].to_numpy(float)
        t_ts = pd.to_datetime(t_sub["datetime"], utc=True)
        t_cl = t_sub["close"].to_numpy(float)
        alive = []
        for cz in valid:
            zr = pd.to_datetime(cz.formed_at, utc=True) + s_dt
            sm = s_ts >= zr
            if sm.any():
                sc = s_cl[sm.to_numpy()]
                if (cz.side == "buy" and (sc < cz.lower).any()) or (cz.side == "sell" and (sc > cz.upper).any()):
                    continue
            tm = t_ts >= zr
            if tm.any():
                tc = t_cl[tm.to_numpy()]
                if (cz.side == "buy" and (tc < cz.lower).any()) or (cz.side == "sell" and (tc > cz.upper).any()):
                    continue
            alive.append(cz)
        z = alive[-1] if alive else None

        last_o = float(t_df.iloc[idx_t]["open"])
        last_c = float(t_df.iloc[idx_t]["close"])
        body_atr = abs(last_c - last_o) / cur_t_atr if cur_t_atr > 0 else 0.0
        chase_atr = 0.0
        z_width_s_atr = 0.0
        z_age_h = 0.0
        raw_struct_sl_dist = 0.0
        sl_clamped_inside_zone = False
        if z is not None:
            chase_atr = ((last_c - z.upper) / cur_t_atr) if side == "buy" else ((z.lower - last_c) / cur_t_atr)
            z_width_s_atr = (z.upper - z.lower) / cur_s_atr if cur_s_atr > 0 else 0.0
            z_age_h = (bar_open - (pd.to_datetime(z.formed_at, utc=True) + s_dt)).total_seconds() / 3600.0
            loc_buf = min(cfg.buffer_atr_mult, cfg.buffer_cap_atr or 0.6) * cur_t_atr
            rec_win = t_sub.tail(max(6, cfg.swing_left * 3))
            if side == "buy":
                raw_stop = min(float(rec_win["low"].min()) - loc_buf, float(z.lower) - loc_buf)
                raw_struct_sl_dist = entry_px - raw_stop
                sl_clamped_inside_zone = sl_px > float(z.lower)
            else:
                raw_stop = max(float(rec_win["high"].max()) + loc_buf, float(z.upper) + loc_buf)
                raw_struct_sl_dist = raw_stop - entry_px
                sl_clamped_inside_zone = sl_px < float(z.upper)

        m_c = float(m_df.iloc[idx_m - 1]["close"])
        m_e = float(m_e21[idx_m - 1])
        m_cnt_atr = (((m_c - m_e) / cur_m_atr) if side == "sell" else ((m_e - m_c) / cur_m_atr)) if cur_m_atr > 0 else 0.0
        s_c = float(s_df.iloc[idx_s - 1]["close"])
        s_e = float(s_e21[idx_s - 1])
        s_cnt_atr = (((s_c - s_e) / cur_s_atr) if side == "sell" else ((s_e - s_c) / cur_s_atr)) if cur_s_atr > 0 else 0.0

        d_c = float(d_df.iloc[idx_d - 1]["close"]) if idx_d >= 1 else 0.0
        d_e = float(d_e21[idx_d - 1]) if idx_d >= 1 else 0.0
        d_cnt = (side == "buy" and d_c < d_e) or (side == "sell" and d_c > d_e)

        ctx = analyze_market_context(
            t_sub,
            s_sub,
            m_ctx_sub,
            trigger_tf=cfg.trigger_tf,
            setup_tf=cfg.setup_tf,
            macro_tf=cfg.macro_tf,
            swing_left=cfg.swing_left,
            macro_swing_left=cfg.macro_swing_left,
        )
        ob_room = _min_ob_room_r(bc, side, entry_px, risk_px, s_df, s_cls, m_df, m_cls)
        ex = _compute_trade_excursion(
            {
                "side": side,
                "entry": entry_px,
                "sl": sl_px,
                "tp": float(tr["tp"]),
                "risk": risk_px,
                "r_mult": float(tr["r_mult"]),
                "lifecycle_note": tr.get("lifecycle_note", ""),
                "outcome": tr["outcome"],
                "entry_utc": bc,
                "exit_utc": ex_utc,
            },
            stream,
        )

        rows_out.append(
            {
                "dt": bc.strftime("%Y-%m-%d %H:%M"),
                "hr": int(bc.hour),
                "side": side,
                "out": tr["outcome"],
                "r": round(float(tr["r_mult"]), 2),
                "tick": bool(tr["tick_exact"]),
                "mfe": round(float(ex.get("mfe_r") or 0.0), 2),
                "mae": round(float(ex.get("mae_r") or 0.0), 2),
                "path": str(ex.get("sl_pathology") or "-"),
                "s_align": bool(s_bias == side),
                "m_sw3_ok": bool(m_bias_3 == side),
                "d1_bias": d_bias,
                "d1_cnt": d_cnt,
                "d1_adx": round(float(d_adx[idx_d - 1]), 1) if idx_d >= 25 and math.isfinite(d_adx[idx_d - 1]) else 0.0,
                "s_adx": round(float(s_adx[idx_s - 1]), 1) if math.isfinite(s_adx[idx_s - 1]) else 0.0,
                "m_adx": round(float(m_adx[idx_m - 1]), 1) if math.isfinite(m_adx[idx_m - 1]) else 0.0,
                "m_cnt": round(m_cnt_atr, 2),
                "s_cnt": round(s_cnt_atr, 2),
                "chase": round(chase_atr, 2),
                "body": round(body_atr, 2),
                "zw_atr": round(z_width_s_atr, 2),
                "z_age_h": round(z_age_h, 1),
                "risk": round(risk_px, 3),
                "raw_sl": round(raw_struct_sl_dist, 3),
                "sl_in_z": sl_clamped_inside_zone,
                "ob_rm": ob_room,
                "phase": ctx.phase,
                "legs": ctx.origin.leg_count,
                "rsi": round(float(t_rsi[idx_t]), 1),
            }
        )

    out_path = ROOT / "scratch" / "o3_research" / "xray_39trades.json"
    out_path.write_text(json.dumps(rows_out, indent=2), encoding="utf-8")
    df_x = pd.DataFrame(rows_out)
    pd.set_option("display.max_columns", 40)
    pd.set_option("display.width", 260)
    pd.set_option("display.max_rows", 100)
    print(df_x.to_string(index=False))

    print("\n=== BREAKDOWN BY FEATURE (ALL 39 vs TICK-EXACT 11 vs AUG15 15) ===")
    for sub_lbl, sub_df in (
        ("ALL_17M (39)", df_x),
        ("YEAR_2026", df_x[df_x["dt"] >= "2026-01-01"]),
        ("AUG15_DEC26 (15)", df_x[df_x["dt"] >= "2026-08-15"]),
        ("TICK_95D (11)", df_x[df_x["tick"]]),
    ):
        print(f"\n--- {sub_lbl}: n={len(sub_df)}, Net={sub_df['r'].sum():+.2f}R ---")
        for cond_name, mask in (
            ("side == buy", sub_df["side"] == "buy"),
            ("side == sell", sub_df["side"] == "sell"),
            ("s_align == True (1h==4h)", sub_df["s_align"]),
            ("s_align == False (1h!=4h)", ~sub_df["s_align"]),
            ("hr in [12..20] (NYMEX)", (sub_df["hr"] >= 12) & (sub_df["hr"] <= 20)),
            ("hr in [13..20] (NY Pit)", (sub_df["hr"] >= 13) & (sub_df["hr"] <= 20)),
            ("hr < 12 (London)", sub_df["hr"] < 12),
            ("sl_in_z == True (SL clamped inside Breaker!)", sub_df["sl_in_z"]),
            ("sl_in_z == False (SL outside Breaker)", ~sub_df["sl_in_z"]),
            ("chase <= 0.85", sub_df["chase"] <= 0.85),
            ("chase > 0.85", sub_df["chase"] > 0.85),
            ("m_cnt <= 0.25", sub_df["m_cnt"] <= 0.25),
            ("m_cnt > 0.25", sub_df["m_cnt"] > 0.25),
            ("ob_rm >= 1.0", sub_df["ob_rm"] >= 1.0),
            ("ob_rm < 1.0", sub_df["ob_rm"] < 1.0),
            ("m_sw3_ok == True", sub_df["m_sw3_ok"]),
            ("z_age_h <= 24h", sub_df["z_age_h"] <= 24.0),
            ("z_age_h > 24h", sub_df["z_age_h"] > 24.0),
        ):
            g = sub_df[mask]
            if len(g) == 0:
                continue
            gw = g[g["r"] > 0]["r"].sum()
            gl = -g[g["r"] < 0]["r"].sum()
            pf = gw / gl if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
            wr = (g["r"] > 0).mean() * 100.0
            print(f"  {cond_name:44s} | n={len(g):2d} | WR={wr:5.1f}% | PF={pf:5.2f} | Net={g['r'].sum():+6.2f}R | MedMFE={g['mfe'].median():.2f}R")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
