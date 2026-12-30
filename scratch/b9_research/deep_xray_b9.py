from __future__ import annotations

import bisect
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app import liquidity_context
from app.smc_strategy import find_unbroken_order_blocks
from app.vector_core import (
    DEFAULT_BASE_TIMEFRAMES,
    VectorFeatureBank,
    compute_vector_metrics,
    load_merged_symbol_tensors,
)
from app.vector_core.event_jump import _compute_single_path_excursion


def main() -> None:
    manifest_p = sorted((ROOT / "scratch" / "b9_research" / "baseline_full").glob("run_*.json"))[-1]
    payload = json.loads(manifest_p.read_text(encoding="utf-8"))
    trades = payload["trades"]

    tensors, frames, stream = load_merged_symbol_tensors(
        "BTCUSDc",
        DEFAULT_BASE_TIMEFRAMES,
        pd.Timestamp("2026-08-15T00:00:00Z"),
        main_ohlcv_dir=ROOT / "data" / "ohlcv",
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
        parquet_ticks_dir=ROOT / "data" / "parquet_ticks",
    )
    t15 = tensors["15min"]
    t1h = tensors["1h"]
    t4h = tensors["4h"]
    fb15 = VectorFeatureBank.from_tensor(t15)
    fb1h = VectorFeatureBank.from_tensor(t1h)
    fb4h = VectorFeatureBank.from_tensor(t4h)

    df1h = frames["1h"].sort_values("datetime").reset_index(drop=True)
    cls1h = (pd.to_datetime(df1h["datetime"], utc=True) + pd.Timedelta(hours=1)).tolist()
    df4h = frames["4h"].sort_values("datetime").reset_index(drop=True)
    cls4h = (pd.to_datetime(df4h["datetime"], utc=True) + pd.Timedelta(hours=4)).tolist()

    rows: list[dict] = []
    for tr in trades:
        en_ts = pd.Timestamp(tr["entry_utc"]).tz_convert("UTC")
        ex_ts = pd.Timestamp(tr["exit_utc"]).tz_convert("UTC")
        en_msc = int(en_ts.timestamp() * 1000)
        ex_msc = int(ex_ts.timestamp() * 1000)
        side = str(tr["side"]).lower()
        is_buy = side == "buy"
        entry = float(tr["entry"])
        sl = float(tr["sl"])
        tp = float(tr["tp"])
        risk = float(tr["risk"])
        r_mult = float(tr["r_mult"])

        exc = _compute_single_path_excursion(
            en_msc=en_msc,
            ex_msc=ex_msc,
            is_buy=is_buy,
            entry=entry,
            sl=sl,
            tp=tp,
            risk=risk,
            r_mult=r_mult,
            outcome=str(tr["outcome"]),
            lifecycle_note=str(tr["lifecycle_note"]),
            stream=stream,
        )

        i15 = int(np.searchsorted(t15.close_msc, en_msc, side="left"))
        if i15 >= t15.size or int(t15.close_msc[i15]) != en_msc:
            i15 = max(0, int(np.searchsorted(t15.close_msc, en_msc, side="right")) - 1)

        o, h, l, c = float(t15.open[i15]), float(t15.high[i15]), float(t15.low[i15]), float(t15.close[i15])
        atr15 = float(fb15.atr14[i15])
        rng = max(h - l, 1e-9)
        body = abs(c - o)
        body_ratio = body / rng
        body_atr = body / max(atr15, 1e-9)
        lead_wick = (h - max(o, c)) if is_buy else (min(o, c) - l)
        lead_wick_ratio = lead_wick / rng
        lead_wick_body = lead_wick / max(body, 1e-9)
        hi_box = float(np.max(t15.high[max(0, i15 - 20) : i15]))
        lo_box = float(np.min(t15.low[max(0, i15 - 20) : i15]))
        box_width_atr = (hi_box - lo_box) / max(atr15, 1e-9)
        chase_atr = ((c - hi_box) if is_buy else (lo_box - c)) / max(atr15, 1e-9)

        ix1h = bisect.bisect_right(cls1h, en_ts) - 1
        ix4h = bisect.bisect_right(cls4h, en_ts) - 1
        s_stretch = 0.0
        if ix1h >= 21:
            sa = float(fb1h.atr14[ix1h])
            se = float(fb1h.ema21[ix1h])
            if sa > 0:
                s_stretch = ((c - se) / sa) if is_buy else ((se - c) / sa)
        m_stretch = 0.0
        if ix4h >= 21:
            ma = float(fb4h.atr14[ix4h])
            me = float(fb4h.ema21[ix4h])
            if ma > 0:
                m_stretch = ((c - me) / ma) if is_buy else ((me - c) / ma)

        min_ob_room_r = 99.0
        opp_s = "sell" if is_buy else "buy"
        for df_gh, cls_gh in ((df1h, cls1h), (df4h, cls4h)):
            ix_h = bisect.bisect_right(cls_gh, en_ts) - 1
            if ix_h < 24:
                continue
            sub_gh = df_gh.iloc[max(0, ix_h - 60) : ix_h + 1].reset_index(drop=True)
            for ob_z in find_unbroken_order_blocks(sub_gh, opp_s, left=2):
                edge_px = float(ob_z.lower) if is_buy else float(ob_z.upper)
                dist_px = (edge_px - entry) if is_buy else (entry - edge_px)
                if dist_px > 0.0:
                    min_ob_room_r = min(min_ob_room_r, dist_px / max(risk, 1e-9))

        min_wall_room_r = 99.0
        if ix1h >= 24:
            sub1h = df1h.iloc[max(0, ix1h - 119) : ix1h + 1].reset_index(drop=True)
            pools = liquidity_context.get_external_liquidity_pools("BTCUSDc", htf_frame=sub1h)
            for p in pools:
                if getattr(p, "side", None) == opp_s:
                    px = float(p.price)
                    dist_px = (px - entry) if is_buy else (entry - px)
                    if dist_px > 0.0:
                        min_wall_room_r = min(min_wall_room_r, dist_px / max(risk, 1e-9))

        rows.append(
            {
                "entry_utc": en_ts,
                "hour": int(en_ts.hour),
                "weekday": int(en_ts.weekday()),
                "is_weekend": int(en_ts.weekday()) >= 5,
                "side": side,
                "outcome": tr["outcome"],
                "r_mult": r_mult,
                "risk": risk,
                "mfe_r": float(exc["mfe_r"]),
                "mae_r": float(exc["mae_r"]),
                "sl_pathology": str(exc["sl_pathology"]),
                "body_ratio": round(body_ratio, 3),
                "body_atr": round(body_atr, 3),
                "lead_wick_ratio": round(lead_wick_ratio, 3),
                "lead_wick_body": round(lead_wick_body, 3),
                "box_width_atr": round(box_width_atr, 3),
                "chase_atr": round(chase_atr, 3),
                "setup_stretch_atr": round(s_stretch, 3),
                "macro_stretch_atr": round(m_stretch, 3),
                "min_ob_room_r": round(min_ob_room_r, 3),
                "min_wall_room_r": round(min_wall_room_r, 3),
            }
        )

    df = pd.DataFrame(rows).sort_values("entry_utc").reset_index(drop=True)
    prev_sl_gap_h: list[float] = []
    last_sl_ts: dict[str, pd.Timestamp] = {}
    for row in df.itertuples(index=False):
        s = row.side
        if s in last_sl_ts:
            prev_sl_gap_h.append(round((row.entry_utc - last_sl_ts[s]).total_seconds() / 3600.0, 2))
        else:
            prev_sl_gap_h.append(999.0)
        if row.outcome == "SL":
            last_sl_ts[s] = row.entry_utc
    df["hours_since_same_side_sl"] = prev_sl_gap_h

    def _report_split(label: str, mask: pd.Series) -> None:
        kept = df[mask]
        rej = df[~mask]
        mk = compute_vector_metrics(kept["r_mult"].to_numpy(), kept["outcome"].tolist())
        mr = compute_vector_metrics(rej["r_mult"].to_numpy(), rej["outcome"].tolist())
        mid_ts = df["entry_utc"].min() + (df["entry_utc"].max() - df["entry_utc"].min()) / 2
        h1 = float(kept.loc[kept["entry_utc"] < mid_ts, "r_mult"].sum()) if not kept.empty else 0.0
        h2 = float(kept.loc[kept["entry_utc"] >= mid_ts, "r_mult"].sum()) if not kept.empty else 0.0
        print(
            f"{label:42s} | KEPT n={mk['n']:2d} Net={mk['net_r']:+6.2f}R PF={mk['pf']:5.2f} WR={mk['wr_pct']:4.1f}% DD={mk['max_dd_r']:4.2f}R (H1={h1:+5.2f}/H2={h2:+5.2f})"
            f" || REJ n={mr['n']:2d} Net={mr['net_r']:+6.2f}R Exp={mr['exp_r']:+6.3f}R"
        )

    print("=== FEATURE CORRELATION / REGIME SPLITS ON B9 (52 TICK-EXACT TRADES) ===")
    _report_split("BASELINE (ALL)", pd.Series(True, index=df.index))
    print("\n--- 1. SESSION & WEEKEND ---")
    _report_split("No Weekend (Mon-Fri)", ~df["is_weekend"])
    _report_split("London+NY Only (06-21 UTC)", (df["hour"] >= 6) & (df["hour"] < 21))
    _report_split("London+NY Mon-Fri", (~df["is_weekend"]) & (df["hour"] >= 6) & (df["hour"] < 21))
    _report_split("Session 06-18 UTC", (df["hour"] >= 6) & (df["hour"] < 18))
    _report_split("Session 05-20 UTC", (df["hour"] >= 5) & (df["hour"] < 20))
    _report_split("Session 07-21 UTC", (df["hour"] >= 7) & (df["hour"] < 21))

    print("\n--- 2. CANDLE ACCEPTANCE vs WICK REJECTION (Wick != Body Close) ---")
    for mbr in (0.45, 0.50, 0.55, 0.60, 0.65):
        _report_split(f"body_ratio >= {mbr:.2f}", df["body_ratio"] >= mbr)
    for lwr in (0.20, 0.25, 0.30, 0.35):
        _report_split(f"lead_wick_ratio <= {lwr:.2f}", df["lead_wick_ratio"] <= lwr)

    print("\n--- 3. ANTI-CLIMAX / EXHAUSTION STRETCH ---")
    for mb_cap in (1.2, 1.4, 1.6, 1.8, 2.0):
        _report_split(f"body_atr <= {mb_cap:.2f}", df["body_atr"] <= mb_cap)
    for mc in (0.4, 0.5, 0.6, 0.75, 0.85):
        _report_split(f"chase_atr <= {mc:.2f}", df["chase_atr"] <= mc)
    for ss in (1.2, 1.5, 1.8, 2.0, 2.5):
        _report_split(f"setup_stretch_atr <= {ss:.2f}", df["setup_stretch_atr"] <= ss)
    for ms in (0.8, 1.0, 1.2, 1.5, 1.8):
        _report_split(f"macro_stretch_atr <= {ms:.2f}", df["macro_stretch_atr"] <= ms)

    print("\n--- 4. BOX COMPRESSION / EXPANSION & DISPLACEMENT ---")
    for dm in (0.55, 0.60, 0.65, 0.70, 0.80):
        _report_split(f"body_atr >= {dm:.2f}", df["body_atr"] >= dm)
    for bw in (3.5, 4.0, 4.5, 5.0, 6.0):
        _report_split(f"box_width_atr <= {bw:.2f}", df["box_width_atr"] <= bw)

    print("\n--- 5. OPPOSING HTF OB ROOM & COOLDOWN ---")
    for obr in (0.6, 0.8, 1.0, 1.2, 1.4):
        _report_split(f"min_ob_room_r >= {obr:.2f}", df["min_ob_room_r"] >= obr)
    for cd in (4.0, 6.0, 8.0, 12.0):
        _report_split(f"same_side_sl_cd >= {cd:.1f}h", df["hours_since_same_side_sl"] >= cd)

    print("\n--- TOP 15 SL TRADES DETAIL ---")
    sl_df = df[df["outcome"] == "SL"]
    cols = [
        "entry_utc", "side", "is_weekend", "mfe_r", "sl_pathology",
        "body_ratio", "body_atr", "chase_atr", "box_width_atr",
        "setup_stretch_atr", "macro_stretch_atr", "min_ob_room_r",
    ]
    print(sl_df[cols].to_string(index=False))


if __name__ == "__main__":
    main()
