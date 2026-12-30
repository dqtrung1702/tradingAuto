from __future__ import annotations

import bisect
import math
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import scripts.backtest_live_parity as btlp
from app.config import get_settings
from app.experimental_flows import TIMEFRAMES, resolve_effective_flow_configs
from app.indicators import atr
from app.smc_strategy import SMCZone, determine_structure_bias, find_unbroken_order_blocks
from app.vector_core import load_merged_symbol_frames


def precompute_b9_simtrades(
    cfg: Any,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[Any],
    start_utc: pd.Timestamp,
) -> list[dict[str, Any]]:
    symbol, flow_id = cfg.symbol, cfg.flow_id
    trig_tf, setup_tf, macro_tf = cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf
    swing_left = int(cfg.swing_left)
    eff_macro_left = int(cfg.macro_swing_left or swing_left)
    live_cent_mode = bool(cfg.live_mode)
    lb = int(cfg.breakout_lookback)

    sl_tp_overrides = {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
        "min_opp_rr": cfg.min_opposing_rr if cfg.min_opposing_rr is not None else btlp.MIN_OPPOSING_RR,
        "max_opp_rr": cfg.max_opposing_rr if cfg.max_opposing_rr is not None else btlp.MAX_OPPOSING_RR,
    }

    t_df = frames[trig_tf].sort_values("datetime").reset_index(drop=True)
    s_df = frames[setup_tf].sort_values("datetime").reset_index(drop=True)
    m_df = frames[macro_tf].sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)

    atr_np = atr(t_df, 14).to_numpy(dtype=np.float64)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    s_atr_arr = atr(s_df, 14).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = btlp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = btlp._build_f15_atr_lookup(frames)
    _, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = btlp._prep_opposing_htf_ob_frames(frames, 1.0)

    o_arr = t_df["open"].to_numpy(dtype=np.float64)
    h_arr = t_df["high"].to_numpy(dtype=np.float64)
    l_arr = t_df["low"].to_numpy(dtype=np.float64)
    c_arr = t_df["close"].to_numpy(dtype=np.float64)

    i0 = max(lb + 10, int(t_cls.searchsorted(start_utc)))
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    out: list[dict[str, Any]] = []

    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if btlp._in_rollover(bc):
            continue
        if live_cent_mode and btlp._check_pit_news_blackout(symbol, bc, news_wins):
            continue
        cur_atr = float(atr_np[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        o, h, l, c = float(o_arr[i]), float(h_arr[i]), float(l_arr[i]), float(c_arr[i])
        if abs(c - o) < float(cfg.displacement_mult) * cur_atr:
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=eff_macro_left))
        mb = cached_m[1]
        if mb is None:
            continue
        if cached_s[0] != idx_s:
            cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
        if cfg.align_setup_bias and cached_s[1] != mb:
            continue

        hi_b = float(np.max(h_arr[i - lb : i]))
        lo_b = float(np.min(l_arr[i - lb : i]))
        prev_c = float(c_arr[i - 1])
        ok = (
            (mb == "buy" and prev_c <= hi_b and c > hi_b and (c - hi_b) <= float(cfg.max_chase_atr) * cur_atr)
            or (mb == "sell" and prev_c >= lo_b and c < lo_b and (lo_b - c) <= float(cfg.max_chase_atr) * cur_atr)
        )
        if not ok:
            continue

        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=mb, kind="range_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = btlp._lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = btlp._compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=float(cfg.buffer_atr_mult), primary_rr=float(cfg.primary_rr),
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **sl_tp_overrides,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        s_ctx = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not btlp._passes_market_context_gate(
            t_sub, s_ctx, m_ctx,
            poi_kind="range_breakout", side=mb,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=cfg.macro_swing_left,
        ):
            continue

        min_ob_room_r = 99.0
        opp_s = "buy" if mb == "sell" else "sell"
        for df_gh, cls_gh in ((h1_gate_df, h1_gate_cls), (h4_gate_df, h4_gate_cls)):
            if df_gh.empty:
                continue
            ix_h = bisect.bisect_right(cls_gh, bc) - 1
            if ix_h < 24:
                continue
            sub_gh = df_gh.iloc[max(0, ix_h - 60) : ix_h + 1].reset_index(drop=True)
            for ob_z in find_unbroken_order_blocks(sub_gh, opp_s, left=2):
                edge_px = float(ob_z.upper) if mb == "sell" else float(ob_z.lower)
                dist_px = (entry - edge_px) if mb == "sell" else (edge_px - entry)
                if dist_px > 0.0:
                    min_ob_room_r = min(min_ob_room_r, dist_px / risk)

        setup_stretch = 0.0
        if idx_s >= 21:
            s_a = float(s_atr_arr[idx_s - 1])
            s_e = float(s_e21_arr[idx_s - 1])
            if math.isfinite(s_a) and s_a > 0:
                setup_stretch = ((c - s_e) / s_a) if mb == "buy" else ((s_e - c) / s_a)

        vol = btlp._estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = btlp._opposing_macro_walls(symbol, mb, s_sub, at_utc=bc)
        sim = btlp._sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if live_cent_mode else [],
        )
        tr = btlp.SimTrade(
            symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
            side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
            tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
            risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
            note=f"bo_{lb}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
        )
        out.append(
            {
                "trade": tr,
                "box_width_atr": (hi_b - lo_b) / cur_atr,
                "setup_stretch": setup_stretch,
                "min_ob_room_r": min_ob_room_r,
            }
        )
    return out


def replay_simtrades(
    events: list[dict[str, Any]],
    start_utc: pd.Timestamp,
    *,
    max_box_width_atr: float | None = None,
    max_setup_stretch: float | None = None,
    min_ob_room_r: float | None = None,
) -> list[btlp.SimTrade]:
    trs: list[btlp.SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    for ev in events:
        tr: btlp.SimTrade = ev["trade"]
        if tr.entry_utc < start_utc:
            continue
        if in_pos_until is not None and tr.entry_utc <= in_pos_until:
            continue
        if max_box_width_atr is not None and ev["box_width_atr"] > max_box_width_atr:
            continue
        if max_setup_stretch is not None and ev["setup_stretch"] > max_setup_stretch:
            continue
        if min_ob_room_r is not None and ev["min_ob_room_r"] < min_ob_room_r:
            continue
        trs.append(tr)
        in_pos_until = tr.exit_utc
    return trs


def save_manifest(out_dir: Path, start_utc: pd.Timestamp, trs: list[btlp.SimTrade], tag: str) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("run_*.json"):
        old.unlink()
    port = btlp.replay_portfolio(trs)
    manifest = btlp.build_backtest_run_manifest(
        trades=trs,
        start_utc=start_utc,
        cli_args={"symbols": "BTCUSDc", "flows": "B9", "variant": tag},
        config_snapshot={"experimental_flows": {"B9": {"variant": tag}}, "symbols": {}},
        cost_model={"BTCUSDc": {"note": "Tick-exact Bid/Ask; OHLC fallback + spread/slippage"}},
        data_quality_by_symbol={},
        portfolio_summary=port,
    )
    return btlp.save_backtest_run_manifest(manifest, out_dir)


def main() -> None:
    settings = get_settings()
    cfgs = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    b9_cfg = cfgs["B9"]
    all_tfs = ("1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h", "1d")
    raw_frames = load_merged_symbol_frames(
        "BTCUSDc",
        all_tfs,
        main_ohlcv_dir=ROOT / settings.ohlcv_dir,
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
    )
    start_1y = pd.Timestamp("2026-01-01T00:00:00Z")
    start_tick = pd.Timestamp("2026-08-15T00:00:00Z")
    stream = btlp.SymbolPriceStream("BTCUSDc", dict(raw_frames), start_1y, ROOT / settings.parquet_dir)
    frames = dict(raw_frames)
    btlp._merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"})
    news_wins = btlp._merge_archived_news_windows("BTCUSDc", btlp._precompute_news_windows_msc("BTCUSDc"))

    events = precompute_b9_simtrades(b9_cfg, frames, stream, news_wins, start_1y)

    for win_name, s_utc in (("tick_exact", start_tick), ("full_1y", start_1y)):
        base_mp = save_manifest(
            ROOT / "scratch" / "b9_research" / win_name / "baseline",
            s_utc,
            replay_simtrades(events, s_utc),
            "baseline",
        )
        print(f"{win_name} baseline: {base_mp}", flush=True)
        for bx, st in ((4.0, 2.3), (4.1, 2.4), (4.2, 2.3), (4.2, 2.4), (4.2, 2.5)):
            tag = f"box{str(bx).replace('.', '')}_st{str(st).replace('.', '')}_ob08"
            mp = save_manifest(
                ROOT / "scratch" / "b9_research" / win_name / tag,
                s_utc,
                replay_simtrades(events, s_utc, max_box_width_atr=bx, max_setup_stretch=st, min_ob_room_r=0.80),
                tag,
            )
            print(f"{win_name} {tag}: {mp}", flush=True)


if __name__ == "__main__":
    main()
