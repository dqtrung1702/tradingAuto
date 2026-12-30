from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sys

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.experimental_flows import resolve_effective_flow_configs
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import find_order_blocks
import scripts.backtest_live_parity as blp


def _unbroken_order_blocks(frame: pd.DataFrame, side: str, left: int = 2) -> list:
    obs = find_order_blocks(frame, side, left=left)
    if not obs or frame.empty or "datetime" not in frame.columns:
        return obs
    times = pd.to_datetime(frame["datetime"], utc=True)
    closes = frame["close"].to_numpy(dtype=float)
    kept = []
    for ob in obs:
        ob_ts = pd.to_datetime(ob.formed_at, utc=True)
        mask = (times > ob_ts).to_numpy()
        if mask.any():
            after_c = closes[mask]
            if side == "buy" and (after_c < ob.lower).any():
                continue
            if side == "sell" and (after_c > ob.upper).any():
                continue
        kept.append(ob)
    return kept


def _summarize(trades: list[blp.SimTrade]) -> dict:
    closed = [t for t in trades if t.outcome != "OPEN"]
    n = len(closed)
    wins = sum(1 for t in closed if t.r_mult > 0)
    net_r = sum(t.r_mult for t in closed)
    gw = sum(t.r_mult for t in closed if t.r_mult > 0)
    gl = abs(sum(t.r_mult for t in closed if t.r_mult < 0))
    pf = (gw / gl) if gl > 1e-6 else (float("inf") if gw > 0 else 0.0)
    eq = pk = mdd = 0.0
    for t in closed:
        eq += t.r_mult
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    win_pct = (wins / n * 100.0) if n else 0.0
    return {"n": n, "net_r": net_r, "pf": pf, "win_pct": win_pct, "mdd": mdd}


def main() -> None:
    settings = get_settings()
    store = ParquetOHLCVStore(settings.ohlcv_dir)
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = Path(settings.parquet_dir)

    sym = "BTCUSDc"
    cfgs = {c.flow_id: c for c in resolve_effective_flow_configs() if c.flow_id in ("B4", "B7")}
    all_tfs = {"1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h", "1d"}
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

    end_utc = pd.Timestamp(datetime.now(timezone.utc))
    start_utc = end_utc - pd.Timedelta(days=180)
    stream = blp.SymbolPriceStream(sym, frames, start_utc, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"})
    news_wins = blp._merge_archived_news_windows(sym, blp._precompute_news_windows_msc(sym))
    mid_utc = start_utc + pd.Timedelta(days=90)

    def _run_cfg(cfg):
        ov = {
            "buffer_cap_atr": cfg.buffer_cap_atr,
            "sl_min_dist": cfg.sl_min_dist,
            "sl_max_dist": cfg.sl_max_dist,
            "max_sl_atr": cfg.max_sl_atr,
            "max_sl_chase_atr": cfg.max_sl_chase_atr,
            "tp_floor_override": cfg.tp_floor,
            "tp_ceiling_override": cfg.tp_ceiling,
        }
        if cfg.poi_kind == "v_reversal_breakout":
            return blp.backtest_v_reversal_breakout_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
                lookback=cfg.breakout_lookback, disp_mult=cfg.displacement_mult,
                max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr, min_stretch_atr=cfg.min_stretch_atr,
                max_macro_e21_overshoot_atr=cfg.max_macro_e21_overshoot_atr,
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                london_ny_only=cfg.london_ny_only,
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=ov,
            )
        return blp.backtest_liq_flip_retest_flow(
            sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, start_utc,
            swing_left=cfg.swing_left,
            disp_mult=cfg.displacement_mult,
            retest_win=cfg.retest_window_bars,
            min_pen=cfg.min_penetration_atr,
            retest_tol=cfg.retest_tol_atr,
            max_pen=cfg.max_penetration_atr,
            max_chase=cfg.max_chase_atr,
            eqh_tol=cfg.eqh_tolerance_atr,
            min_pool_score=cfg.min_pool_score,
            exclude_htf_swing=cfg.exclude_htf_swing,
            buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr,
            align_setup=cfg.align_setup_bias,
            london_ny_only=cfg.london_ny_only,
            session_start_utc=cfg.session_start_utc,
            session_end_utc=cfg.session_end_utc,
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            live_cent_mode=bool(cfg.live_mode),
            sl_tp_overrides=ov,
        )

    for fid in ("B4", "B7"):
        cfg = cfgs[fid]
        blp.find_order_blocks = find_order_blocks
        base_trs = _run_cfg(cfg)
        blp.find_order_blocks = _unbroken_order_blocks
        prop_trs = _run_cfg(cfg)
        blp.find_order_blocks = find_order_blocks

        b_sum = _summarize(base_trs)
        p_sum = _summarize(prop_trs)
        b_h1 = _summarize([t for t in base_trs if t.entry_utc < mid_utc])
        b_h2 = _summarize([t for t in base_trs if t.entry_utc >= mid_utc])
        p_h1 = _summarize([t for t in prop_trs if t.entry_utc < mid_utc])
        p_h2 = _summarize([t for t in prop_trs if t.entry_utc >= mid_utc])

        base_keys = {(t.entry_utc, t.side) for t in base_trs}
        prop_keys = {(t.entry_utc, t.side) for t in prop_trs}
        added = [t for t in prop_trs if (t.entry_utc, t.side) not in base_keys]
        removed = [t for t in base_trs if (t.entry_utc, t.side) not in prop_keys]

        print(f"=== {fid} ({cfg.poi_kind}, room_r={cfg.min_opposing_htf_ob_room_r}) [180d] ===")
        print(f"  Baseline : n={b_sum['n']} Net={b_sum['net_r']:+.2f}R PF={b_sum['pf']:.2f} Win={b_sum['win_pct']:.1f}% MaxDD={b_sum['mdd']:.2f}R | H1={b_h1['net_r']:+.2f}R(n={b_h1['n']}) H2={b_h2['net_r']:+.2f}R(n={b_h2['n']})")
        print(f"  Proposed : n={p_sum['n']} Net={p_sum['net_r']:+.2f}R PF={p_sum['pf']:.2f} Win={p_sum['win_pct']:.1f}% MaxDD={p_sum['mdd']:.2f}R | H1={p_h1['net_r']:+.2f}R(n={p_h1['n']}) H2={p_h2['net_r']:+.2f}R(n={p_h2['n']})")
        print(f"  Added={len(added)} (Net={sum(t.r_mult for t in added):+.2f}R), Removed={len(removed)} (Net={sum(t.r_mult for t in removed):+.2f}R)")


if __name__ == "__main__":
    main()
