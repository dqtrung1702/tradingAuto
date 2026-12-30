from __future__ import annotations

import pickle
import sys
from pathlib import Path
from typing import Any
from unittest.mock import patch

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import backtest_live_parity as blp
from app.config import get_settings
from app.configs import BE_TRIGGER_RR, BTC_SAME_SIDE_SL_COOLDOWN_HOURS, get_symbol_profile
from portfolio_replay import replay_portfolio

RAW_CACHE_PATH = ROOT / "scratch" / "btc_b1_b9_raw.pkl"
CACHE_PATH = ROOT / "scratch" / "btc_b1_b9_trades.pkl"
SYMBOL = "BTCUSDc"


def collect_trades() -> tuple[list[Any], dict[str, tuple[str, str, str]]]:
    if CACHE_PATH.exists():
        with CACHE_PATH.open("rb") as f:
            return pickle.load(f)

    if RAW_CACHE_PATH.exists():
        with RAW_CACHE_PATH.open("rb") as f:
            captured = pickle.load(f)
    else:
        captured = []
        orig_replay = blp.replay_portfolio

        def _capture_replay(trades: Any, **kwargs: Any) -> Any:
            captured.extend(list(trades))
            return orig_replay(trades, **kwargs)

        argv_backup = list(sys.argv)
        sys.argv = [
            "backtest_live_parity.py",
            "--symbols",
            SYMBOL,
            "--flows",
            "B1,B2,B3,B4,B5,B6,B7,B8,B9",
            "--full",
            "--no-save-manifest",
        ]
        try:
            with patch.object(blp, "replay_portfolio", side_effect=_capture_replay):
                blp.main()
        finally:
            sys.argv = argv_backup

        with RAW_CACHE_PATH.open("wb") as f:
            pickle.dump(captured, f)

    exp_cfgs = {c.flow_id.upper(): c for c in blp._load_experimental_configs() if c.symbol.upper() == SYMBOL}
    prof = get_symbol_profile(SYMBOL)
    tf_map: dict[str, tuple[str, str, str]] = {"B1": (prof.trigger_tf, prof.setup_tf, prof.macro_tf)}
    for fid, cfg in exp_cfgs.items():
        tf_map[fid] = (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf)

    settings = get_settings()
    store = blp.ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    frames = {tf: store.load_frame(tf, SYMBOL) for tf in ("5min", "15min", "1h", "2h", "4h")}
    start_utc = min(t.entry_utc for t in captured) - pd.Timedelta(days=1) if captured else pd.Timestamp.utcnow()
    stream = blp.SymbolPriceStream(SYMBOL, frames, start_utc, ROOT / "data" / "parquet_ticks")

    for t in captured:
        t.be_utc = None
        if "direct_sl" in t.lifecycle_note:
            continue
        entry_msc = int(t.entry_utc.timestamp() * 1000)
        exit_msc = int(t.exit_utc.timestamp() * 1000)
        ts_arr, bid_arr, ask_arr, _ = stream.slice_after(entry_msc, max_days=14)
        if len(ts_arr) == 0:
            continue
        mask_win = ts_arr <= exit_msc
        ts_w = ts_arr[mask_win]
        px_w = bid_arr[mask_win] if t.side == "buy" else ask_arr[mask_win]
        if len(px_w) == 0:
            continue
        trig_px = t.entry + float(BE_TRIGGER_RR) * t.risk if t.side == "buy" else t.entry - float(BE_TRIGGER_RR) * t.risk
        hit = np.flatnonzero(px_w >= trig_px) if t.side == "buy" else np.flatnonzero(px_w <= trig_px)
        if len(hit) > 0:
            t.be_utc = pd.to_datetime(int(ts_w[hit[0]]), unit="ms", utc=True)

    with CACHE_PATH.open("wb") as f:
        pickle.dump((captured, tf_map), f)
    return captured, tf_map


def eval_with_hedge_guard(
    trades: list[Any],
    tf_map: dict[str, tuple[str, str, str]],
    mode: str,
) -> dict[str, Any]:
    ordered = sorted(trades, key=lambda t: (t.entry_utc, t.exit_utc))
    base_res = replay_portfolio(ordered)
    if mode == "baseline":
        accepted = base_res.accepted
        rejected_hedge: list[Any] = []
    else:
        accepted = []
        rejected_hedge = []
        by_key: dict[tuple[str, str], list[Any]] = {}
        btc_sl_exits: dict[tuple[str, str], list[Any]] = {}
        cd_h = float(BTC_SAME_SIDE_SL_COOLDOWN_HOURS)
        cd_delta = pd.Timedelta(hours=cd_h) if cd_h > 0 else None
        for t in ordered:
            sym_up = str(t.symbol).upper()
            fid_up = str(t.flow_id).upper()
            key = (sym_up, fid_up)
            hist = by_key.get(key, [])
            if any(prev.exit_utc > t.entry_utc for prev in hist):
                continue
            day = t.entry_utc.tz_convert("UTC").date()
            flow_day_r = sum(
                float(p.r_mult)
                for p in hist
                if p.exit_utc <= t.entry_utc and p.exit_utc.tz_convert("UTC").date() == day
            )
            if flow_day_r <= -3.0:
                continue
            sd = str(t.side).lower()
            if cd_delta is not None and any(px <= t.entry_utc < px + cd_delta for px in btc_sl_exits.get((fid_up, sd), ())):
                continue

            opp_sd = "sell" if sd == "buy" else "buy"
            blocked = False
            for prev in accepted:
                if prev.exit_utc <= t.entry_utc:
                    continue
                if str(prev.side).lower() != opp_sd:
                    continue
                if mode == "no_hedge_at_risk_same_macro":
                    if tf_map.get(fid_up, (None, None, None))[2] != tf_map.get(str(prev.flow_id).upper(), (None, None, None))[2]:
                        continue
                elif mode == "no_hedge_at_risk_same_tier":
                    if tf_map.get(fid_up, (None, None, None))[1:] != tf_map.get(str(prev.flow_id).upper(), (None, None, None))[1:]:
                        continue
                be_t = getattr(prev, "be_utc", None)
                if be_t is None or be_t > t.entry_utc:
                    blocked = True
                    break

            if blocked:
                rejected_hedge.append(t)
                continue

            accepted.append(t)
            by_key.setdefault(key, []).append(t)
            is_sl = str(t.outcome).upper() == "SL"
            if cd_delta is not None and is_sl:
                btc_sl_exits.setdefault((fid_up, sd), []).append(t.exit_utc)

    def calc_metrics(tx: list[Any]) -> dict[str, float]:
        if not tx:
            return {"n": 0, "net_r": 0.0, "pf": 0.0, "win_pct": 0.0, "max_dd_r": 0.0}
        rs = [float(x.r_mult) for x in tx]
        wins = [r for r in rs if r > 0]
        losses = [-r for r in rs if r < 0]
        pf = (sum(wins) / sum(losses)) if losses else 999.0
        eq = 0.0
        pk = 0.0
        dd = 0.0
        for r in rs:
            eq += r
            pk = max(pk, eq)
            dd = max(dd, pk - eq)
        return {
            "n": len(tx),
            "net_r": sum(rs),
            "pf": pf,
            "win_pct": (len(wins) / len(tx)) * 100.0,
            "max_dd_r": dd,
        }

    m_all = calc_metrics(accepted)
    mid = ordered[len(ordered) // 2].entry_utc if ordered else pd.Timestamp.utcnow()
    m_h1 = calc_metrics([t for t in accepted if t.entry_utc < mid])
    m_h2 = calc_metrics([t for t in accepted if t.entry_utc >= mid])
    m_rej = calc_metrics(rejected_hedge)
    return {"mode": mode, "all": m_all, "h1": m_h1, "h2": m_h2, "rejected": m_rej}


if __name__ == "__main__":
    trades, tf_map = collect_trades()
    print(f"Total raw trades B1..B9: {len(trades)}")
    for mode in ("baseline", "no_hedge_at_risk_all", "no_hedge_at_risk_same_macro", "no_hedge_at_risk_same_tier"):
        res = eval_with_hedge_guard(trades, tf_map, mode)
        a, h1, h2, rj = res["all"], res["h1"], res["h2"], res["rejected"]
        print(
            f"[{mode:28s}] n={a['n']:3d} | Net={a['net_r']:+6.2f}R | PF={a['pf']:.2f} | "
            f"Win={a['win_pct']:5.1f}% | DD={a['max_dd_r']:5.2f}R | "
            f"H1={h1['net_r']:+6.2f}R | H2={h2['net_r']:+6.2f}R | "
            f"Rej={rj['n']:2d} ({rj['net_r']:+5.2f}R)"
        )
