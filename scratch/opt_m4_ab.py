from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import Settings
from app.configs import get_risk_profile, get_symbol_profile
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from scripts import backtest_live_parity as blp


def _load_symbol_env(sym: str, start_utc: pd.Timestamp, store: ParquetOHLCVStore, tuning_store: ParquetOHLCVStore, parquet_dir: Path):
    all_tfs = {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h", "1d"}
    frames: dict[str, pd.DataFrame] = {}
    for tf in all_tfs:
        df_main = store.load_frame(tf, sym)
        df_tune = tuning_store.load_frame(tf, sym)
        if not df_main.empty and not df_tune.empty:
            m_df = pd.concat(
                [
                    df_tune.assign(datetime=pd.to_datetime(df_tune["datetime"], utc=True)),
                    df_main.assign(datetime=pd.to_datetime(df_main["datetime"], utc=True)),
                ],
                ignore_index=True,
            )
            frames[tf] = m_df.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
        elif not df_main.empty:
            frames[tf] = df_main
        else:
            frames[tf] = df_tune
    stream = blp.SymbolPriceStream(sym, frames, start_utc, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"})
    for tf in ("15min", "30min", "1h", "4h"):
        blp._ensure_tf_frame(frames, tf)
    news_wins = blp._merge_archived_news_windows(sym, blp._precompute_news_windows_msc(sym))
    return frames, stream, news_wins


def _metrics(trs: list[blp.SimTrade]) -> dict[str, float | int]:
    closed = [t for t in trs if t.outcome != "OPEN"]
    n = len(closed)
    net_r = round(sum(t.r_mult for t in closed), 2)
    gw = sum(t.r_mult for t in closed if t.r_mult > 0)
    gl = abs(sum(t.r_mult for t in closed if t.r_mult < 0))
    pf = round(gw / gl, 2) if gl > 1e-6 else (99.0 if gw > 0 else 0.0)
    wr = round(sum(1 for t in closed if t.r_mult > 0) / n * 100.0, 1) if n else 0.0
    sl_pct = round(sum(1 for t in closed if t.outcome == "SL") / n * 100.0, 1) if n else 0.0
    eq = pk = dd = 0.0
    for t in closed:
        eq += t.r_mult
        pk = max(pk, eq)
        dd = max(dd, pk - eq)
    mid = n // 2
    h1_r = round(sum(t.r_mult for t in closed[:mid]), 2) if mid else 0.0
    h2_r = round(sum(t.r_mult for t in closed[mid:]), 2) if n - mid else 0.0
    return {"n": n, "net_r": net_r, "pf": pf, "wr": wr, "sl_pct": sl_pct, "dd": round(dd, 2), "h1": h1_r, "h2": h2_r}


def _save_cand_manifest(out_path: Path, start_utc: pd.Timestamp, trades: list[blp.SimTrade], tag: str) -> None:
    manifest = blp.build_backtest_run_manifest(
        cli_args=f"scratch/opt_m4_ab.py:{tag}",
        start_utc=start_utc,
        config_snapshot={"tag": tag},
        cost_model={},
        data_quality_by_symbol={},
        trades=trades,
        now_utc=datetime.now(timezone.utc),
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False, default=str), encoding="utf-8")


def main() -> None:
    base_manifest = json.loads((ROOT / "scratch/opt_m4_full_j1e1g1/run_20261220T064340Z_74b13a2b.json").read_text(encoding="utf-8"))
    start_utc = pd.Timestamp(base_manifest["start_utc"])
    snap = base_manifest["config_snapshot"]["symbols"]

    settings = Settings()
    store = ParquetOHLCVStore(ROOT / settings.ohlcv_dir)
    tuning_store = ParquetOHLCVStore(ROOT / "data/tuning_ohlcv")
    parquet_dir = ROOT / settings.parquet_dir

    env_eur = _load_symbol_env("EURUSDc", start_utc, store, tuning_store, parquet_dir)
    env_gbp = _load_symbol_env("GBPUSDc", start_utc, store, tuning_store, parquet_dir)
    env_jpy = _load_symbol_env("USDJPYc", start_utc, store, tuning_store, parquet_dir)

    e1_cfg = snap["EURUSDc"]["E1"]
    e1_prof = get_symbol_profile("EURUSDc")
    print("=== H1: align_setup_bias=True on E1 & G1 ===")
    e1_aligned_trs = blp.backtest_sfp_flow(
        "EURUSDc", "E1", e1_cfg["trigger_tf"], e1_cfg["setup_tf"], e1_cfg["macro_tf"],
        env_eur[0], env_eur[1], env_eur[2], start_utc,
        swing_left=e1_cfg["swing_left"], min_pen=e1_cfg["min_pen"], max_pen=e1_cfg["max_pen"],
        min_wick=e1_cfg["min_wick"], eqh_tol=e1_cfg["eqh_tol"], buf_mult=e1_cfg["buffer_atr_mult"],
        primary_rr=e1_cfg["primary_rr"], allow_counter_setup=False,
        min_pool_score=e1_cfg["min_pool_score"], exclude_htf_swing=e1_cfg["exclude_htf_swing"],
        london_ny_only=bool(getattr(e1_prof, "l2_london_ny_only", False)),
        apply_antitrap_shield=e1_cfg["live_cent_mode"], use_select_target=True,
        live_cent_mode=e1_cfg["live_cent_mode"], sl_tp_overrides=e1_cfg["sl_tp_overrides"],
    )
    print("E1 align_setup=True:", _metrics(e1_aligned_trs))
    _save_cand_manifest(ROOT / "scratch/opt_m4_ab_runs/e1_align.json", start_utc, e1_aligned_trs, "e1_align")

    g1_cfg = snap["GBPUSDc"]["G1"]
    g1_aligned_trs = blp.backtest_l1_v2_flow(
        "GBPUSDc", g1_cfg["trigger_tf"], g1_cfg["setup_tf"], g1_cfg["macro_tf"],
        env_gbp[0], env_gbp[1], env_gbp[2], start_utc,
        ob_only=g1_cfg["ob_only"], composite_poi=g1_cfg["composite_poi"],
        swing_left=g1_cfg["swing_left"], disp_mult=g1_cfg["displacement_mult"],
        buf_mult=g1_cfg["buffer_atr_mult"], primary_rr=g1_cfg["primary_rr"],
        align_setup=True, london_ny_only=g1_cfg["london_ny_only"],
        max_chase=g1_cfg["max_chase_atr"], max_mss_body=g1_cfg["max_mss_body_atr"],
        live_cent_mode=g1_cfg["live_cent_mode"], sl_tp_overrides=g1_cfg["sl_tp_overrides"],
    )
    for x in g1_aligned_trs:
        x.flow_id = "G1"
    print("G1 align_setup=True:", _metrics(g1_aligned_trs))
    _save_cand_manifest(ROOT / "scratch/opt_m4_ab_runs/g1_align.json", start_utc, g1_aligned_trs, "g1_align")

    print("\n=== H2: E1 buffer_atr_mult plateau ===")
    for buf in (0.65, 0.80, 0.95, 1.10):
        trs = blp.backtest_sfp_flow(
            "EURUSDc", "E1", e1_cfg["trigger_tf"], e1_cfg["setup_tf"], e1_cfg["macro_tf"],
            env_eur[0], env_eur[1], env_eur[2], start_utc,
            swing_left=e1_cfg["swing_left"], min_pen=e1_cfg["min_pen"], max_pen=e1_cfg["max_pen"],
            min_wick=e1_cfg["min_wick"], eqh_tol=e1_cfg["eqh_tol"], buf_mult=buf,
            primary_rr=e1_cfg["primary_rr"], allow_counter_setup=True,
            min_pool_score=e1_cfg["min_pool_score"], exclude_htf_swing=e1_cfg["exclude_htf_swing"],
            london_ny_only=bool(getattr(e1_prof, "l2_london_ny_only", False)),
            apply_antitrap_shield=e1_cfg["live_cent_mode"], use_select_target=True,
            live_cent_mode=e1_cfg["live_cent_mode"], sl_tp_overrides=e1_cfg["sl_tp_overrides"],
        )
        print(f"E1 buf={buf:.2f}:", _metrics(trs))

    print("\n=== H2: G1 displacement_mult x buffer_atr_mult plateau ===")
    for disp in (0.40, 0.50, 0.60, 0.70, 0.80):
        for buf in (0.65, 0.80, 0.95, 1.10):
            trs = blp.backtest_l1_v2_flow(
                "GBPUSDc", g1_cfg["trigger_tf"], g1_cfg["setup_tf"], g1_cfg["macro_tf"],
                env_gbp[0], env_gbp[1], env_gbp[2], start_utc,
                ob_only=g1_cfg["ob_only"], composite_poi=g1_cfg["composite_poi"],
                swing_left=g1_cfg["swing_left"], disp_mult=disp,
                buf_mult=buf, primary_rr=g1_cfg["primary_rr"],
                align_setup=False, london_ny_only=g1_cfg["london_ny_only"],
                max_chase=g1_cfg["max_chase_atr"], max_mss_body=g1_cfg["max_mss_body_atr"],
                live_cent_mode=g1_cfg["live_cent_mode"], sl_tp_overrides=g1_cfg["sl_tp_overrides"],
            )
            print(f"G1 disp={disp:.2f} buf={buf:.2f}:", _metrics(trs))

    print("\n=== H3: J1 trigger_tf (15min vs 30min) x disp x rr ===")
    j1_cfg = snap["USDJPYc"]["J1"]
    for tf in ("15min", "30min"):
        for disp in (0.40, 0.50, 0.60, 0.70, 0.80):
            for rr in (1.3, 1.4, 1.5, 1.6):
                trs = blp.backtest_l1_v2_flow(
                    "USDJPYc", tf, j1_cfg["setup_tf"], j1_cfg["macro_tf"],
                    env_jpy[0], env_jpy[1], env_jpy[2], start_utc,
                    ob_only=j1_cfg["ob_only"], composite_poi=j1_cfg["composite_poi"],
                    swing_left=j1_cfg["swing_left"], disp_mult=disp,
                    buf_mult=j1_cfg["buffer_atr_mult"], primary_rr=rr,
                    align_setup=j1_cfg["align_setup"], london_ny_only=j1_cfg["london_ny_only"],
                    max_chase=j1_cfg["max_chase_atr"], max_mss_body=j1_cfg["max_mss_body_atr"],
                    live_cent_mode=j1_cfg["live_cent_mode"], sl_tp_overrides=j1_cfg["sl_tp_overrides"],
                )
                print(f"J1 tf={tf:5s} disp={disp:.2f} rr={rr:.1f}:", _metrics(trs))


if __name__ == "__main__":
    main()
