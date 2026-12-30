from __future__ import annotations

import json
import math
from pathlib import Path
import subprocess
import sys

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.configs import (
    EFFECTIVE_BUFFER_CAP_ATR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    resolve_dynamic_sl_tp_bounds,
)
from app.experimental_flows import TIMEFRAMES, resolve_effective_flow_configs
from app.indicators import atr
from tools.radartrading_ops.roster_ssot import check_open_positions_for_flow

PY = str(ROOT / ".venv" / "Scripts" / "python.exe")
BTC_FLOWS = ["B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12"]


def main() -> int:
    out_dir = ROOT / "scratch" / "tournaments" / "btc_sl_tp_28d" / "baseline"
    out_dir.mkdir(parents=True, exist_ok=True)
    fixed_path = out_dir / "run_baseline_28d.json"

    if not fixed_path.exists():
        cmd = [
            PY,
            str(ROOT / "scripts" / "backtest_live_parity.py"),
            "--symbols",
            "BTCUSDc",
            "--flows",
            ",".join(BTC_FLOWS),
            "--days",
            "28",
            "--manifest-dir",
            str(out_dir),
        ]
        proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
        if proc.returncode != 0:
            print(proc.stdout)
            print(proc.stderr, file=sys.stderr)
            return proc.returncode
        manifests = sorted(out_dir.glob("run_*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
        if not manifests:
            raise RuntimeError("No baseline manifest generated")
        fixed_path.write_text(manifests[0].read_text(encoding="utf-8"), encoding="utf-8")

    autopsy_out = ROOT / "scratch" / "tournaments" / "btc_sl_tp_28d" / "autopsy_28d.json"
    if not autopsy_out.exists():
        cmd_aut = [
            PY,
            str(ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "scripts" / "entry_autopsy.py"),
            "--manifest",
            str(fixed_path),
            "--flows",
            ",".join(BTC_FLOWS),
            "--out-json",
            str(autopsy_out),
        ]
        subprocess.run(cmd_aut, cwd=ROOT, capture_output=True, text=True, encoding="utf-8")

    data = json.loads(fixed_path.read_text(encoding="utf-8"))
    trades = data.get("trades") or []

    start_raw = (data.get("window") or {}).get("start_utc") or data.get("start_utc")
    start_utc = pd.to_datetime(start_raw, utc=True)
    tf_frames: dict[str, pd.DataFrame] = {}
    tf_atrs: dict[str, pd.Series] = {}
    for tf in ("3min", "5min", "9min", "15min", "1h", "4h"):
        pq_path = ROOT / "data" / "ohlcv" / tf / "BTCUSDc" / "data.parquet"
        if pq_path.exists():
            df = pd.read_parquet(pq_path)
            if not df.empty:
                df = df.sort_values("datetime").reset_index(drop=True)
                df["dt_utc"] = pd.to_datetime(df["datetime"], utc=True)
                tf_frames[tf] = df
                tf_atrs[tf] = atr(df, period=14)

    df15 = tf_frames["15min"]
    sub15 = df15[df15["dt_utc"] >= start_utc]
    med_px = float(sub15["close"].median())
    reg_atr15 = float(atr(df15.tail(2450), period=14).tail(2400).median())

    print(f"=== BTC 28D BASELINE & ATR SL/TP MECHANICS ({start_utc.isoformat()} -> {df15['dt_utc'].max().isoformat()}) ===")
    print(f"BTC median_px_28d={med_px:.1f} | regime_atr_15m={reg_atr15:.2f} | total_btc_trades_28d={len(trades)}")
    for tf in ("3min", "5min", "9min", "15min", "1h"):
        df_t = tf_frames[tf]
        a_s = tf_atrs[tf][df_t["dt_utc"] >= start_utc].dropna()
        print(f"  ATR({tf:5s}) 28d: p25={float(a_s.quantile(0.25)):6.1f} | med={float(a_s.median()):6.1f} | p75={float(a_s.quantile(0.75)):6.1f}")

    aut_data = json.loads(autopsy_out.read_text(encoding="utf-8")) if autopsy_out.exists() else {}
    aut_flows = aut_data.get("flows") or {}

    cfgs = {c.flow_id: c for c in resolve_effective_flow_configs() if c.symbol.upper() == "BTCUSDC"}
    print("\n--- PER-FLOW CONFIG, EFFECTIVE BOUNDS & 28D TRADE GEOMETRY ---")
    for fid in BTC_FLOWS:
        cfg = cfgs[fid]
        open_info = check_open_positions_for_flow(fid)
        open_cnt = len(open_info) if isinstance(open_info, list) else len(open_info.get("open_positions") or [])
        is_sfp = cfg.poi_kind in ("sfp_sweep", "key_liquidity_sfp")
        eff_buf_cap = cfg.buffer_cap_atr if cfg.buffer_cap_atr is not None else EFFECTIVE_BUFFER_CAP_ATR
        eff_max_sl_atr = cfg.max_sl_atr if cfg.max_sl_atr is not None else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
        tf_mins = TIMEFRAMES[cfg.trigger_tf].total_seconds() / 60.0
        max_tf_sc = round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)
        tp_tf_sc = round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)
        dyn_b = resolve_dynamic_sl_tp_bounds(
            "BTCUSDc",
            sl_min_override=cfg.sl_min_dist,
            sl_max_override=cfg.sl_max_dist,
            tp_floor_override=cfg.tp_floor,
            tp_ceiling_override=cfg.tp_ceiling,
            max_tf_scale=max_tf_sc,
            tp_tf_scale=tp_tf_sc,
            regime_atr_15m=reg_atr15,
            current_price=med_px,
        )
        df_tr = tf_frames[cfg.trigger_tf]
        med_atr = float(tf_atrs[cfg.trigger_tf][df_tr["dt_utc"] >= start_utc].dropna().median())
        min_d = max(float(dyn_b["sl_min_override"] or dyn_b["abs_min_dist"]), med_atr * 0.85)
        atr_cap_d = med_atr * float(eff_max_sl_atr)
        max_d = max(min_d, min(float(dyn_b["sl_max_dist"]), atr_cap_d))

        f_trades = [t for t in trades if (t.get("flow_id") or t.get("flow")) == fid]
        n = len(f_trades)
        net_r = sum(float(t.get("r_multiple") or 0.0) for t in f_trades)
        pos_r = sum(float(t.get("r_multiple") or 0.0) for t in f_trades if float(t.get("r_multiple") or 0.0) > 0)
        neg_r = abs(sum(float(t.get("r_multiple") or 0.0) for t in f_trades if float(t.get("r_multiple") or 0.0) < 0))
        pf = (pos_r / neg_r) if neg_r > 0 else (99.0 if pos_r > 0 else 0.0)
        wins = sum(1 for t in f_trades if float(t.get("r_multiple") or 0.0) > 0)
        wr = (100.0 * wins / n) if n else 0.0
        sl_cnt = sum(1 for t in f_trades if str(t.get("outcome") or "").upper() == "SL")
        tp_cnt = sum(1 for t in f_trades if str(t.get("outcome") or "").upper() == "TP")
        be_tr_cnt = n - sl_cnt - tp_cnt

        sl_dists = []
        tp_dists = []
        rr_effs = []
        floor_clamped = 0
        max_clamped = 0
        tp_floor_clamped = 0
        for t in f_trades:
            ep = float(t.get("entry") or 0.0)
            slp = float(t.get("sl") or t.get("initial_sl") or 0.0)
            tpp = float(t.get("tp") or t.get("initial_tp") or 0.0)
            if ep > 0 and slp > 0 and tpp > 0:
                sd = abs(ep - slp)
                td = abs(tpp - ep)
                sl_dists.append(sd)
                tp_dists.append(td)
                if sd > 0:
                    rr_effs.append(td / sd)
                b_t = resolve_dynamic_sl_tp_bounds(
                    "BTCUSDc",
                    sl_min_override=cfg.sl_min_dist,
                    sl_max_override=cfg.sl_max_dist,
                    tp_floor_override=cfg.tp_floor,
                    tp_ceiling_override=cfg.tp_ceiling,
                    max_tf_scale=max_tf_sc,
                    tp_tf_scale=tp_tf_sc,
                    regime_atr_15m=reg_atr15,
                    current_price=ep,
                )
                f_ref = float(b_t["sl_min_override"] or b_t["abs_min_dist"])
                if abs(sd - f_ref) <= 5.0:
                    floor_clamped += 1
                elif sd >= max_d - 5.0:
                    max_clamped += 1
                if abs(td - float(b_t["tp_floor"])) <= 5.0:
                    tp_floor_clamped += 1

        med_sd = float(np.median(sl_dists)) if sl_dists else 0.0
        med_td = float(np.median(tp_dists)) if tp_dists else 0.0
        med_rr = float(np.median(rr_effs)) if rr_effs else 0.0
        mode_s = "LIVE " if cfg.live_mode else "PAPER"
        af = aut_flows.get(fid) or {}
        path_counts = (af.get("sl_pathology") or {}).get("counts") or {}
        mfe_sl = [float(t.get("mfe_r") or 0.0) for t in f_trades if str(t.get("outcome") or "").upper() == "SL" and t.get("mfe_r") is not None]
        med_mfe_sl = float(np.median(mfe_sl)) if mfe_sl else 0.0
        print(
            f"[{fid:3s}] {mode_s} | {cfg.poi_kind:20s} | tf={cfg.trigger_tf:5s}/{cfg.setup_tf:5s} | open={open_cnt} | "
            f"buf={cfg.buffer_atr_mult:.2f}(cap={eff_buf_cap:.2f}) maxSL_atr={eff_max_sl_atr:.2f} chaseSL={cfg.max_sl_chase_atr} rr={cfg.primary_rr:.2f} | "
            f"scale={dyn_b['regime_scale']:.2f} medATR={med_atr:5.1f} effSL=[{min_d:5.0f}..{max_d:5.0f}](atrCap={atr_cap_d:5.0f}) effTP=[{dyn_b['tp_floor']:5.0f}..{dyn_b['tp_ceiling']:5.0f}]"
        )
        print(
            f"      28d: n={n:2d} Net={net_r:+6.2f}R PF={pf:5.2f} WR={wr:4.1f}% (TP={tp_cnt} BE/TR={be_tr_cnt} SL={sl_cnt}) | "
            f"medSL={med_sd:5.0f}({med_sd/med_atr if med_atr else 0:.2f}xATR) medTP={med_td:5.0f} effRR={med_rr:.2f} | "
            f"floorClamp={floor_clamped}/{n} maxClamp={max_clamped}/{n} tpFloorClamp={tp_floor_clamped}/{n} | medMFE_SL={med_mfe_sl:.2f}R path={path_counts}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
