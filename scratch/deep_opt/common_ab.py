from __future__ import annotations

from pathlib import Path
import sys
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.ohlcv_store import ParquetOHLCVStore
from scripts.backtest_live_parity import (
    SimTrade,
    SymbolPriceStream,
    _merge_archived_news_windows,
    _merge_ohlcv_from_ticks,
    _precompute_news_windows_msc,
)


def load_symbol_bundle(
    symbol: str,
    tfs: set[str],
    start_utc: pd.Timestamp,
) -> tuple[dict[str, pd.DataFrame], SymbolPriceStream, list[tuple[int, int, str]]]:
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    frames: dict[str, pd.DataFrame] = {}
    all_tfs = set(tfs) | {"15min", "1h", "4h", "1d"}
    for tf in all_tfs:
        df_main = store.load_frame(tf, symbol)
        df_tune = tuning_store.load_frame(tf, symbol)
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
    stream = SymbolPriceStream(symbol, frames, start_utc, parquet_dir)
    _merge_ohlcv_from_ticks(
        frames,
        stream,
        {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"},
    )
    news_wins = _merge_archived_news_windows(symbol, _precompute_news_windows_msc(symbol))
    return frames, stream, news_wins


def _calc_pf(rs: list[float]) -> float:
    gp = sum(r for r in rs if r > 0)
    gl = abs(sum(r for r in rs if r < 0))
    if gl <= 1e-9:
        return 99.0 if gp > 0 else 0.0
    return round(gp / gl, 2)


def _calc_dd(rs: list[float]) -> float:
    eq = pk = mdd = 0.0
    for r in rs:
        eq += r
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    return round(mdd, 2)


def eval_metrics(trades: list[SimTrade]) -> dict[str, Any]:
    closed = [t for t in trades if t.outcome != "OPEN"]
    n = len(closed)
    if n == 0:
        return {
            "n": 0, "tp": 0, "trail": 0, "be": 0, "sl": 0,
            "wr_pct": 0.0, "sl_pct": 0.0, "net_r": 0.0, "pf": 0.0,
            "max_dd": 0.0, "exp_r": 0.0, "h1_net_r": 0.0, "h2_net_r": 0.0,
            "h1_pf": 0.0, "h2_pf": 0.0, "prior_sl_pct": 0.0, "tail_sl_pct": 0.0,
        }
    rs = [float(t.r_mult) for t in closed]
    tp_c = sum(1 for t in closed if t.outcome == "TP")
    tr_c = sum(1 for t in closed if t.outcome == "TRAIL")
    be_c = sum(1 for t in closed if t.outcome == "BE")
    sl_c = sum(1 for t in closed if t.outcome == "SL")
    mid = n // 2
    h1_rs = rs[:mid]
    h2_rs = rs[mid:]
    tail_n = max(3, min(10, n // 3))
    prior_trs = closed[:-tail_n]
    tail_trs = closed[-tail_n:]
    prior_sl = (sum(1 for t in prior_trs if t.outcome == "SL") / len(prior_trs) * 100.0) if prior_trs else 0.0
    tail_sl = (sum(1 for t in tail_trs if t.outcome == "SL") / len(tail_trs) * 100.0) if tail_trs else 0.0
    return {
        "n": n,
        "tp": tp_c,
        "trail": tr_c,
        "be": be_c,
        "sl": sl_c,
        "wr_pct": round((tp_c + tr_c) / n * 100.0, 1),
        "sl_pct": round(sl_c / n * 100.0, 1),
        "net_r": round(sum(rs), 2),
        "pf": _calc_pf(rs),
        "max_dd": _calc_dd(rs),
        "exp_r": round(sum(rs) / n, 3),
        "h1_net_r": round(sum(h1_rs), 2),
        "h2_net_r": round(sum(h2_rs), 2),
        "h1_pf": _calc_pf(h1_rs),
        "h2_pf": _calc_pf(h2_rs),
        "prior_sl_pct": round(prior_sl, 1),
        "tail_sl_pct": round(tail_sl, 1),
    }


def make_sl_tp_ov(cfg: Any) -> dict[str, Any]:
    return {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
    }


def compare_ab(base_trades: list[SimTrade], cand_trades: list[SimTrade]) -> dict[str, Any]:
    bm = eval_metrics(base_trades)
    cm = eval_metrics(cand_trades)
    base_map = {(t.flow_id, t.entry_utc.isoformat(), t.side): t for t in base_trades if t.outcome != "OPEN"}
    cand_keys = {(t.flow_id, t.entry_utc.isoformat(), t.side) for t in cand_trades if t.outcome != "OPEN"}
    rejected = [t for k, t in base_map.items() if k not in cand_keys]
    saved_sl_r = abs(sum(float(t.r_mult) for t in rejected if t.r_mult < 0))
    clipped_win_r = sum(float(t.r_mult) for t in rejected if t.r_mult > 0)
    rej_n = len(rejected)
    rej_exp = round(sum(float(t.r_mult) for t in rejected) / rej_n, 3) if rej_n else 0.0
    return {
        "base": bm,
        "cand": cm,
        "delta_net_r": round(cm["net_r"] - bm["net_r"], 2),
        "delta_pf": round(cm["pf"] - bm["pf"], 2),
        "delta_dd": round(cm["max_dd"] - bm["max_dd"], 2),
        "rejected_n": rej_n,
        "rejected_exp_r": rej_exp,
        "saved_sl_r": round(saved_sl_r, 2),
        "clipped_win_r": round(clipped_win_r, 2),
    }
