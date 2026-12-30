import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd
from app.indicators import atr
from app.ohlcv_store import ParquetOHLCVStore
from app.configs import get_settings
from scripts import backtest_live_parity as bt

base_manifest = json.loads(Path("scratch/autopsy_runs/run_20261222T010542Z_bb8e5bf8.json").read_text(encoding="utf-8"))
start_utc = pd.Timestamp(base_manifest["start_utc"])

settings = get_settings()
store = ParquetOHLCVStore(settings.ohlcv_dir)
tuning_store = ParquetOHLCVStore("data/tuning/ohlcv")
frames = {}
for tf in ["15min", "1h", "4h"]:
    df_main = store.load_frame(tf, "XAUUSDc")
    df_tune = tuning_store.load_frame(tf, "XAUUSDc")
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

stream = bt.SymbolPriceStream("XAUUSDc", frames, start_utc, Path(settings.parquet_dir))
bt._merge_ohlcv_from_ticks(frames, stream, {"15min", "1h", "4h"})
news_msc = bt._merge_archived_news_windows("XAUUSDc", bt._precompute_news_windows_msc("XAUUSDc"))
cfg = next(c for c in bt._load_experimental_configs() if c.flow_id == "X7")
cfg_sl_tp_ov = {
    "buffer_cap_atr": cfg.buffer_cap_atr,
    "sl_min_dist": cfg.sl_min_dist,
    "sl_max_dist": cfg.sl_max_dist,
    "max_sl_atr": cfg.max_sl_atr,
    "max_sl_chase_atr": cfg.max_sl_chase_atr,
    "tp_floor_override": cfg.tp_floor,
    "tp_ceiling_override": cfg.tp_ceiling,
}

orig_passes = bt._passes_market_context_gate

def run_and_save(out_path, late_hr, max_st1h):
    def patched_gate(t_sub, s_ctx, m_ctx, **kwargs):
        if not orig_passes(t_sub, s_ctx, m_ctx, **kwargs):
            return False
        if late_hr is not None and max_st1h is not None and len(t_sub) > 0 and len(s_ctx) >= 21:
            t_dt = bt.TIMEFRAMES.get(kwargs.get("trig_tf", "15min"), pd.Timedelta(minutes=15))
            bc = pd.to_datetime(t_sub.iloc[-1]["datetime"], utc=True) + t_dt
            if int(bc.hour) >= late_hr:
                s_c = s_ctx["close"].astype(float)
                e21 = float(s_c.ewm(span=21, adjust=False).mean().iloc[-1])
                a1 = float(atr(s_ctx, 14).iloc[-1])
                px = float(t_sub.iloc[-1]["close"])
                side = str(kwargs.get("side", "")).lower()
                if a1 > 0:
                    st = ((e21 - px) / a1) if side == "sell" else ((px - e21) / a1)
                    if st > max_st1h:
                        return False
        return True

    bt._passes_market_context_gate = patched_gate
    try:
        trades = bt.backtest_ema_flow(
            "XAUUSDc", "X7", cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_msc, start_utc,
            swing_left=cfg.swing_left,
            disp_mult=cfg.displacement_mult, max_body_mult=cfg.max_mss_body_atr,
            buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
            london_ny_only=cfg.london_ny_only,
            session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
            align_setup=cfg.align_setup_bias, max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
            live_cent_mode=True, sl_tp_overrides=cfg_sl_tp_ov,
        )
    finally:
        bt._passes_market_context_gate = orig_passes

    m = dict(base_manifest)
    m["trades"] = [
        {
            "symbol": t.symbol,
            "flow_id": t.flow_id,
            "entry_utc": t.entry_utc.isoformat(),
            "exit_utc": t.exit_utc.isoformat(),
            "side": t.side,
            "entry": float(t.entry),
            "sl": float(t.sl),
            "final_sl": float(t.final_sl),
            "tp": float(t.tp),
            "final_tp": float(t.final_tp),
            "exit_px": float(t.exit_px),
            "risk": float(t.risk),
            "volume": float(t.volume),
            "outcome": t.outcome,
            "r_mult": float(t.r_mult),
            "note": t.note,
            "lifecycle_note": t.lifecycle_note,
            "tick_exact": bool(t.tick_exact),
        }
        for t in trades
    ]
    Path(out_path).parent.mkdir(parents=True, exist_ok=True)
    Path(out_path).write_text(json.dumps(m, indent=2), encoding="utf-8")

run_and_save("scratch/exp_htf_wall_gate/baseline/run_x7_base.json", None, None)
run_and_save("scratch/exp_htf_wall_gate/candidate/run_x7_cand.json", 15, 1.5)
print("Saved both manifests.")
