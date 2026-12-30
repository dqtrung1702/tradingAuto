from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings
from app.configs.symbol_profiles import get_symbol_profile
from app.ohlcv_store import ParquetOHLCVStore
from scripts.backtest_live_parity import (
    L1_MAX_MSS_BODY_ATR,
    SymbolPriceStream,
    _ensure_tf_frame,
    _merge_archived_news_windows,
    _merge_ohlcv_from_ticks,
    _precompute_news_windows_msc,
    backtest_l1_v2_flow,
)


def _save_manifest(out_path: Path, start_utc: pd.Timestamp, trades: list) -> None:
    rows = []
    for t in trades:
        rows.append(
            {
                "symbol": t.symbol,
                "flow_id": "X1",
                "entry_utc": t.entry_utc.isoformat(),
                "exit_utc": t.exit_utc.isoformat(),
                "side": t.side,
                "entry": t.entry,
                "sl": t.sl,
                "final_sl": t.final_sl,
                "tp": t.tp,
                "final_tp": t.final_tp,
                "exit_px": t.exit_px,
                "risk": t.risk,
                "volume": t.volume,
                "outcome": t.outcome,
                "r_mult": t.r_mult,
                "note": t.note,
                "lifecycle_note": t.lifecycle_note,
                "tick_exact": t.tick_exact,
            }
        )
    payload = {
        "schema_version": 1,
        "start_utc": start_utc.isoformat(),
        "trades": rows,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def main() -> int:
    sym = "XAUUSDc"
    prof = get_symbol_profile(sym)
    start_utc = pd.Timestamp("2025-12-21T12:01:21.700695+00:00")
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    all_tfs = ("1min", "3min", "5min", "9min", "15min", "30min", "45min", "1h", "2h", "3h", "4h")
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
            frames[tf] = (
                m_df.drop_duplicates("datetime", keep="last")
                .sort_values("datetime", kind="mergesort")
                .reset_index(drop=True)
            )
        elif not df_main.empty:
            frames[tf] = df_main
        else:
            frames[tf] = df_tune
    stream = SymbolPriceStream(sym, frames, start_utc, parquet_dir)
    _merge_ohlcv_from_ticks(
        frames,
        stream,
        {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"},
    )
    news_wins = _merge_archived_news_windows(sym, _precompute_news_windows_msc(sym))
    for _tf in (prof.trigger_tf, prof.setup_tf, prof.macro_tf, "15min"):
        _ensure_tf_frame(frames, _tf)

    sl_tp_ov = {
        "buffer_cap_atr": getattr(prof, "l1_buffer_cap_atr", None),
        "sl_min_dist": getattr(prof, "l1_sl_min_dist", None),
        "sl_max_dist": getattr(prof, "l1_sl_max_dist", None),
        "max_sl_atr": getattr(prof, "l1_max_sl_atr", None),
        "max_sl_chase_atr": getattr(prof, "l1_max_sl_chase_atr", None),
        "tp_floor_override": getattr(prof, "l1_tp_floor", None),
        "tp_ceiling_override": getattr(prof, "l1_tp_ceiling", None),
    }

    base_kw = dict(
        symbol=sym,
        trig_tf=prof.trigger_tf,
        setup_tf=prof.setup_tf,
        macro_tf=prof.macro_tf,
        frames=frames,
        stream=stream,
        news_windows_msc=news_wins,
        start_utc=start_utc,
        ob_only=bool(prof.l1_ob_only),
        composite_poi=bool(getattr(prof, "l1_composite_poi", False)),
        swing_left=int(prof.default_swing_left),
        disp_mult=float(prof.default_displacement_mult),
        buf_mult=float(prof.default_buffer_atr_mult),
        primary_rr=float(prof.default_primary_rr),
        align_setup=bool(getattr(prof, "l1_align_setup", False)),
        london_ny_only=bool(getattr(prof, "l1_london_ny_only", False)),
        trigger_invalidation=bool(getattr(prof, "l1_trigger_invalidation", False)),
        max_chase=float(getattr(prof, "l1_default_max_chase_atr", 2.0)),
        max_mss_body=float(L1_MAX_MSS_BODY_ATR),
        max_macro_e21_counter_atr=getattr(prof, "l1_max_macro_e21_counter_atr", None),
        live_cent_mode=bool(getattr(prof, "l1_live_mode", False)),
        sl_tp_overrides=sl_tp_ov,
        carry_busy_until=None,
    )

    variants = [
        ("cnt_e21_0.25", {"max_macro_e21_counter_atr": 0.25}),
        ("cnt_e21_0.35", {"max_macro_e21_counter_atr": 0.35}),
        ("cnt_e21_0.50", {"max_macro_e21_counter_atr": 0.50}),
        ("cnt_e21_0.75", {"max_macro_e21_counter_atr": 0.75}),
        ("chase_1.25", {"max_chase": 1.25}),
        ("chase_1.50", {"max_chase": 1.50}),
        ("chase_1.75", {"max_chase": 1.75}),
        ("mss_body_1.25", {"max_mss_body": 1.25}),
        ("mss_body_1.45", {"max_mss_body": 1.45}),
        ("trig_inv_true", {"trigger_invalidation": True}),
    ]

    out_dir = ROOT / "scratch" / "x1_opt" / "candidates"
    for name, ov in variants:
        kw = dict(base_kw)
        kw.update(ov)
        trs = backtest_l1_v2_flow(**kw)
        _save_manifest(out_dir / f"{name}.json", start_utc, trs)
        net_r = sum(x.r_mult for x in trs)
        sl_cnt = sum(1 for x in trs if x.outcome == "SL")
        print(f"{name:16s} | n={len(trs):2d} | SL={sl_cnt:2d} | Net={net_r:+.2f}R", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
