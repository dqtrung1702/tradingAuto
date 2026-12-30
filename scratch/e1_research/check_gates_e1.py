from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import scratch.e1_research.blind_oos_validation_e1 as v
from app.sl_drift import compute_rolling_sl_drift


def check_wf_and_drift(name: str, base_trs: list[dict], cand_trs: list[dict]) -> None:
    b_df = pd.DataFrame(base_trs)
    c_df = pd.DataFrame(cand_trs)
    mid_ts = b_df["bar_close"].min() + (b_df["bar_close"].max() - b_df["bar_close"].min()) / 2

    def _m(df: pd.DataFrame) -> tuple[int, float, float]:
        if df.empty:
            return 0, 0.0, 0.0
        r = df["r"]
        gw = float(r[r > 0].sum())
        gl = float(-r[r < 0].sum())
        pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
        return len(df), round(float(r.sum()), 2), pf

    bh1 = _m(b_df[b_df["bar_close"] < mid_ts])
    bh2 = _m(b_df[b_df["bar_close"] >= mid_ts])
    ch1 = _m(c_df[c_df["bar_close"] < mid_ts]) if not c_df.empty else (0, 0.0, 0.0)
    ch2 = _m(c_df[c_df["bar_close"] >= mid_ts]) if not c_df.empty else (0, 0.0, 0.0)

    h1_ok = (ch1[1] >= bh1[1] - 0.5) and (ch1[0] == 0 or ch1[2] >= min(1.0, bh1[2]))
    h2_ok = (ch2[1] >= bh2[1] - 0.5) and (ch2[0] == 0 or ch2[2] >= min(1.0, bh2[2]))
    c_drift = compute_rolling_sl_drift(c_df, time_key="bar_close", outcome_key="outcome", include_daily_series=False)
    print(
        f"  {name:34s} | H1: {bh1} -> {ch1} ({'OK' if h1_ok else 'FAIL'}) "
        f"| H2: {bh2} -> {ch2} ({'OK' if h2_ok else 'FAIL'}) "
        f"| Drift: {c_drift['drift_status']} (alert={c_drift['alert']})"
    )


def collect_accepted(cands: list[dict], w_s: pd.Timestamp, w_e: pd.Timestamp, pred) -> list[dict]:
    in_pos_until = None
    out = []
    for c in cands:
        bc = c["bar_close"]
        if bc < w_s or bc >= w_e:
            continue
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if not pred(c):
            continue
        out.append(c)
        in_pos_until = c["exit_utc"]
    return out


def main() -> None:
    s = v.blp.get_settings()
    cfgs = v.blp._load_experimental_configs()
    cfg = next(c for c in cfgs if c.flow_id == "E1")
    frames = v.blp.load_merged_symbol_frames(
        "EURUSDc",
        ["1min", "5min", "15min", "30min", "1h", "4h", "1d"],
        main_ohlcv_dir=v.ROOT / s.ohlcv_dir,
        tuning_ohlcv_dir=v.ROOT / "data" / "tuning" / "ohlcv",
    )
    stream = v.blp.SymbolPriceStream("EURUSDc", frames, v.ALL_START, v.ROOT / s.parquet_dir)
    v.blp._merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "30min", "1h", "4h"})
    for tf in ("15min", "30min", "1h", "4h", "1d"):
        v.blp._ensure_tf_frame(frames, tf)
    nw = v.blp._merge_archived_news_windows("EURUSDc", v.blp._precompute_news_windows_msc("EURUSDc"))
    cands = v.precompute_fast_all(frames, stream, nw, cfg)

    candidates = [
        ("A: s_adx<=22.5", lambda c: c["s_adx"] <= 22.5),
        ("A+B_noncnt: s_adx<=22.5 + d1!=opp", lambda c: c["s_adx"] <= 22.5 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"])),
        ("A+B_strict: s_adx<=22.5 + d1==side", lambda c: c["s_adx"] <= 22.5 and c["d1_bias_2"] == c["side"]),
        ("A+B_noncnt(23.5): s_adx<=23.5+d1!=opp", lambda c: c["s_adx"] <= 23.5 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"])),
    ]

    for w_lbl, w_s, w_e in v.WINDOWS:
        print(f"\n=== {w_lbl} ===")
        base_trs = collect_accepted(cands, w_s, w_e, lambda c: True)
        for c_lbl, c_fn in candidates:
            m = v.eval_window(cands, w_s, w_e, c_fn)
            print(v.fmt(c_lbl, m))
            check_wf_and_drift(c_lbl, base_trs, collect_accepted(cands, w_s, w_e, c_fn))


if __name__ == "__main__":
    main()
