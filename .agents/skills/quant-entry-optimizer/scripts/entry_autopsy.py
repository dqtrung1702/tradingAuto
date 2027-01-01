from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[4]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings
from app.sl_drift import compute_rolling_sl_drift
from app.vector_core import (
    compute_vector_metrics,
    lifecycle_mfe_floor as _vc_lifecycle_mfe_floor,
    load_merged_symbol_frames as _vc_load_merged_symbol_frames,
)
from app.vector_core.event_jump import _compute_single_path_excursion as _vc_compute_single_path_excursion
from backtest_live_parity import SymbolPriceStream, _ensure_tf_frame
from tools.radartrading_ops.diagnostics import (
    ANTI_HUNT_FLAG_WEIGHTS,
    _slice_closed_bars_no_lookahead,
    compute_anti_hunt_forensics,
)
from tools.radartrading_ops.roster_ssot import get_flows_roster_ssot

ALL_AUTOPSY_TFS: tuple[str, ...] = (
    "1min",
    "3min",
    "5min",
    "9min",
    "15min",
    "20min",
    "30min",
    "45min",
    "1h",
    "2h",
    "3h",
    "4h",
    "1d",
)


def _load_ssot_flow_ids(root_dir: Path = ROOT) -> list[str]:
    seed_path = root_dir / "configs" / "flows_seed.json"
    if seed_path.is_file():
        try:
            raw = json.loads(seed_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict) and raw:
                ids = [str(k).strip().upper() for k in raw.keys() if str(k).strip()]
                if ids:
                    return ids
        except Exception:
            pass
    from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS

    return [str(c.flow_id).strip().upper() for c in DEFAULT_EXPERIMENTAL_FLOWS]


def _load_symbol_streams(symbols: list[str], start_utc: pd.Timestamp) -> dict[str, SymbolPriceStream]:
    settings = get_settings()
    main_ohlcv_dir = ROOT / settings.ohlcv_dir
    tune_ohlcv_dir = ROOT / "data" / "tuning" / "ohlcv"
    parquet_dir = ROOT / settings.parquet_dir
    all_tfs = ALL_AUTOPSY_TFS
    streams: dict[str, SymbolPriceStream] = {}
    for sym in sorted(set(symbols)):
        frames = _vc_load_merged_symbol_frames(
            sym,
            all_tfs,
            main_ohlcv_dir=main_ohlcv_dir,
            tuning_ohlcv_dir=tune_ohlcv_dir,
        )
        stream_obj = SymbolPriceStream(sym, frames, start_utc, parquet_dir)
        stream_obj._autopsy_frames = frames
        streams[sym] = stream_obj
    return streams


def _session_bucket(ts: pd.Timestamp) -> str:
    h = int(ts.hour)
    if 21 <= h or h == 0 and int(ts.minute) < 30:
        return "Rollover(21-00:30)"
    if h < 6:
        return "Asia(00:30-06)"
    if h < 13:
        return "London(06-13)"
    return "NY(13-21)"


def _group_stats(df: pd.DataFrame) -> dict[str, Any]:
    if df.empty:
        return {"n": 0, "net_r": 0.0, "pf": 0.0, "wr_pct": 0.0, "sl_pct": 0.0, "exp_r": 0.0, "max_dd_r": 0.0}
    return compute_vector_metrics(
        df["r_mult"].to_numpy(dtype=np.float64),
        df["outcome"].tolist(),
    )


def _canonical_note(note: Any) -> str:
    txt = str(note or "").strip()
    if not txt:
        return "(none)"
    txt = re.sub(r"\s*\([0-9.,\s+-]+\)", "", txt).strip()
    return txt or "(none)"


def _canonical_lifecycle(note: Any) -> str:
    txt = str(note or "").strip()
    if not txt:
        return "(none)"
    txt = re.sub(r"\([^)]*\)", "", txt)
    txt = re.sub(r"@[0-9.+-]+", "", txt)
    parts = [p.strip() for p in txt.split("->") if p.strip()]
    return " -> ".join(parts) if parts else "(none)"


def _lifecycle_mfe_floor(note: str, r_mult: float, tp_rr: float) -> float:
    return _vc_lifecycle_mfe_floor(note, r_mult, tp_rr)


def _enrich_excursions(trades_df: pd.DataFrame, streams: dict[str, SymbolPriceStream]) -> pd.DataFrame:
    mfe_list: list[float] = []
    mae_list: list[float] = []
    post_1r_list: list[bool] = []
    post_extra_mae_list: list[float] = []
    sl_class_list: list[str] = []

    for row in trades_df.itertuples(index=False):
        sym = str(row.symbol)
        entry = float(row.entry)
        sl = float(row.sl)
        tp = float(getattr(row, "tp", entry))
        risk = max(float(getattr(row, "risk", 0.0) or abs(entry - sl)), 1e-9)
        lc_raw = str(getattr(row, "lifecycle_note", "") or "")
        en_msc = int(row.entry_utc.timestamp() * 1000)
        ex_msc = max(en_msc, int(row.exit_utc.timestamp() * 1000))
        res = _vc_compute_single_path_excursion(
            en_msc=en_msc,
            ex_msc=ex_msc,
            is_buy=(str(row.side).lower() == "buy"),
            entry=entry,
            sl=sl,
            tp=tp,
            risk=risk,
            r_mult=float(row.r_mult),
            outcome=str(row.outcome).upper(),
            lifecycle_note=lc_raw,
            stream=streams.get(sym),
        )
        mfe_list.append(float(res["mfe_r"]))
        mae_list.append(float(res["mae_r"]))
        post_1r_list.append(bool(res["post_sl_1r_12h"]))
        post_extra_mae_list.append(float(res["post_sl_extra_mae_r"]))
        sl_class_list.append(str(res["sl_pathology"]))

    out = trades_df.copy()
    out["mfe_r"] = mfe_list
    out["mae_r"] = mae_list
    out["post_sl_1r_12h"] = post_1r_list
    out["post_sl_extra_mae_r"] = post_extra_mae_list
    out["sl_pathology"] = sl_class_list
    return out


def _enrich_anti_hunt(
    trades_df: pd.DataFrame,
    streams: dict[str, Any],
    roster_flows: dict[str, dict[str, Any]],
) -> pd.DataFrame:
    scores: list[int] = []
    tiers: list[str] = []
    flags_list: list[list[str]] = []
    clamped_list: list[bool] = []
    magnet_cnt_list: list[int] = []
    belly_cnt_list: list[int] = []
    cold_entry_list: list[bool] = []

    for row in trades_df.itertuples(index=False):
        sym = str(row.symbol)
        fid = str(getattr(row, "flow_id", "") or "").strip().upper()
        stream_obj = streams.get(sym)
        sym_frames = getattr(stream_obj, "_autopsy_frames", None) if stream_obj is not None else None
        f_meta = roster_flows.get(fid) or {}
        tfs = f_meta.get("timeframes") or {}
        trig_tf = str(tfs.get("trigger_tf") or "5min")
        setup_tf = str(tfs.get("setup_tf") or "1h")
        macro_tf = str(tfs.get("macro_tf") or "4h")
        sw_left = int((f_meta.get("key_params") or {}).get("swing_left") or 2)

        if isinstance(sym_frames, dict) and sym_frames:
            for tf_k in (trig_tf, setup_tf, macro_tf):
                _ensure_tf_frame(sym_frames, tf_k)
            entry_ts = pd.Timestamp(row.entry_utc)
            c_trig = _slice_closed_bars_no_lookahead(sym_frames.get(trig_tf, pd.DataFrame()), trig_tf, entry_ts)
            c_setup = _slice_closed_bars_no_lookahead(sym_frames.get(setup_tf, pd.DataFrame()), setup_tf, entry_ts)
            c_macro = _slice_closed_bars_no_lookahead(sym_frames.get(macro_tf, pd.DataFrame()), macro_tf, entry_ts)
            fh = compute_anti_hunt_forensics(
                causal_trig=c_trig,
                causal_setup=c_setup,
                causal_macro=c_macro,
                setup_tf=setup_tf,
                macro_tf=macro_tf,
                entry_utc=entry_ts,
                trade_side=str(row.side),
                entry=float(row.entry),
                sl=float(row.sl),
                swing_left=sw_left,
            )
        else:
            fh = compute_anti_hunt_forensics(
                causal_trig=pd.DataFrame(),
                causal_setup=pd.DataFrame(),
                causal_macro=pd.DataFrame(),
                setup_tf=setup_tf,
                macro_tf=macro_tf,
                entry_utc=pd.Timestamp(row.entry_utc),
                trade_side=str(row.side),
                entry=float(row.entry),
                sl=float(row.sl),
                swing_left=sw_left,
            )

        vflags = list(fh["vulnerability_flags"])
        scores.append(int(fh["exposure_score"]))
        tiers.append(str(fh["exposure_tier"]))
        flags_list.append(vflags)
        clamped_list.append(bool(fh["mid_air_clamped_sl"]))
        magnet_cnt_list.append(len(fh["unswept_magnets"]))
        belly_cnt_list.append(len(fh["poi_belly_traps"]))
        cold_entry_list.append("PRE_SWEEP_COLD_ENTRY" in vflags)

    out = trades_df.copy()
    out["anti_hunt_score"] = scores
    out["anti_hunt_tier"] = tiers
    out["anti_hunt_flags"] = flags_list
    out["mid_air_clamped_sl"] = clamped_list
    out["unswept_magnet_cnt"] = magnet_cnt_list
    out["poi_belly_trap_cnt"] = belly_cnt_list
    out["pre_sweep_cold_entry"] = cold_entry_list
    return out


def _build_anti_hunt_summary(closed: pd.DataFrame) -> dict[str, Any]:
    if closed.empty or "anti_hunt_tier" not in closed.columns:
        return {"diagnosed_n": 0, "tier_counts": {}, "flag_rates_pct": {}, "by_flow": {}}
    diag = closed[closed["anti_hunt_tier"] != "INSUFFICIENT_DATA"].reset_index(drop=True)
    diag_n = int(len(diag))
    if diag_n == 0:
        return {"diagnosed_n": 0, "tier_counts": {}, "flag_rates_pct": {}, "by_flow": {}}

    tier_counts = {str(k): int(v) for k, v in diag["anti_hunt_tier"].value_counts().items()}
    sl_diag = diag[diag["outcome"].astype(str).str.upper() == "SL"]
    hunt_diag = sl_diag[sl_diag["sl_pathology"].isin(["STOP_HUNT_INDUCEMENT", "DEEP_EARLY_ENTRY"])]

    flag_rates: dict[str, dict[str, float]] = {}
    for flag_name in ANTI_HUNT_FLAG_WEIGHTS:
        all_hit = int(sum(1 for fl in diag["anti_hunt_flags"] if flag_name in fl))
        sl_hit = int(sum(1 for fl in sl_diag["anti_hunt_flags"] if flag_name in fl))
        ht_hit = int(sum(1 for fl in hunt_diag["anti_hunt_flags"] if flag_name in fl))
        flag_rates[flag_name] = {
            "all_pct": round(all_hit / diag_n * 100.0, 1),
            "sl_pct": round(sl_hit / len(sl_diag) * 100.0, 1) if len(sl_diag) > 0 else 0.0,
            "hunted_sl_pct": round(ht_hit / len(hunt_diag) * 100.0, 1) if len(hunt_diag) > 0 else 0.0,
        }

    by_flow: dict[str, dict[str, Any]] = {}
    if "flow_id" in diag.columns:
        for fid, grp in diag.groupby("flow_id", dropna=False):
            fn = int(len(grp))
            exposed_n = int((grp["anti_hunt_tier"] == "EXPOSED_BAIT").sum())
            clamped_n = int(grp["mid_air_clamped_sl"].astype(bool).sum())
            mag_n = int((grp["unswept_magnet_cnt"].astype(int) > 0).sum())
            cold_n = int(grp["pre_sweep_cold_entry"].astype(bool).sum())
            by_flow[str(fid)] = {
                "diagnosed_n": fn,
                "mean_exposure_score": round(float(grp["anti_hunt_score"].mean()), 1),
                "exposed_bait_pct": round(exposed_n / fn * 100.0, 1),
                "mid_air_clamped_pct": round(clamped_n / fn * 100.0, 1),
                "unswept_magnet_pct": round(mag_n / fn * 100.0, 1),
                "pre_sweep_cold_pct": round(cold_n / fn * 100.0, 1),
            }

    return {
        "diagnosed_n": diag_n,
        "tier_counts": tier_counts,
        "flag_rates_pct": flag_rates,
        "by_flow": by_flow,
    }


def _print_anti_hunt_section(closed: pd.DataFrame) -> dict[str, Any]:
    report = _build_anti_hunt_summary(closed)
    print("\n--- CONTRARIAN ANTI-HUNT EXPOSURE & SL MAGNET FORENSICS ---")
    if report["diagnosed_n"] == 0:
        print("  No local multi-TF OHLCV context loaded for pre-entry anti-hunt forensics.")
        return report
    tc = report["tier_counts"]
    dn = report["diagnosed_n"]
    print(
        f"  Diagnosed={dn} | STEALTH={tc.get('STEALTH', 0)} ({tc.get('STEALTH', 0) / dn * 100.0:.1f}%) | "
        f"MODERATE={tc.get('MODERATE', 0)} ({tc.get('MODERATE', 0) / dn * 100.0:.1f}%) | "
        f"EXPOSED_BAIT={tc.get('EXPOSED_BAIT', 0)} ({tc.get('EXPOSED_BAIT', 0) / dn * 100.0:.1f}%)"
    )
    for flag_name, rates in report["flag_rates_pct"].items():
        print(
            f"  {flag_name:36s}: All={rates['all_pct']:5.1f}% | SL={rates['sl_pct']:5.1f}% | "
            f"HuntedSL={rates['hunted_sl_pct']:5.1f}%"
        )
    return report


def _print_sl_drift_section(closed: pd.DataFrame) -> dict[str, Any]:
    overall_drift = compute_rolling_sl_drift(closed, time_key="entry_utc", outcome_key="outcome")
    flow_drifts: dict[str, dict[str, Any]] = {}
    print("\n--- TEMPORAL SL DRIFT & TAIL CREEP (ROLLING SL DEGRADATION) ---")
    print(
        f"  Portfolio Overall : Status={overall_drift['drift_status']} | OverallSL={overall_drift['overall_sl_pct']:.1f}% "
        f"({overall_drift['sl_cnt']}/{overall_drift['n']} across {overall_drift['active_days']}d) | "
        f"Prior->Tail={overall_drift['prior_sl_pct']:.1f}%->{overall_drift['tail_sl_pct']:.1f}% "
        f"(d={overall_drift['tail_sl_delta_pct']:+.1f}%) | Slope={overall_drift['daily_sl_slope_pct_per_day']:+.2f}%/d | "
        f"TailStreak={overall_drift['tail_sl_trade_streak']} trades / {overall_drift['tail_sl_day_streak']}d"
    )
    if "flow_id" in closed.columns:
        print(
            f"\n  {'Flow':8s} | {'n':>4s} | {'Days':>4s} | {'SL%':>5s} | {'Prior->Tail SL%':>17s} | "
            f"{'Slope/d':>8s} | {'Roll3(S->L)':>13s} | {'Streak(T/D)':>11s} | {'Status'}"
        )
        print("  " + "-" * 102)
        for fid, grp in closed.groupby("flow_id", dropna=False):
            fid_str = str(fid)
            fd = compute_rolling_sl_drift(grp, time_key="entry_utc", outcome_key="outcome")
            flow_drifts[fid_str] = fd
            pt_txt = f"{fd['prior_sl_pct']:4.0f}% -> {fd['tail_sl_pct']:4.0f}%"
            r3_txt = f"{fd['roll3_start_sl_pct']:4.0f}%->{fd['roll3_latest_sl_pct']:4.0f}%"
            st_txt = f"{fd['tail_sl_trade_streak']:2d}t / {fd['tail_sl_day_streak']:2d}d"
            print(
                f"  {fid_str:8s} | {fd['n']:4d} | {fd['active_days']:4d} | {fd['overall_sl_pct']:5.1f} | "
                f"{pt_txt:>17s} | {fd['daily_sl_slope_pct_per_day']:+7.2f}% | {r3_txt:>13s} | "
                f"{st_txt:>11s} | {fd['drift_status']}"
            )
    series = overall_drift.get("daily_series") or []
    if len(series) > 0 and len(flow_drifts) <= 2:
        tail_view = series[-10:]
        traj = " | ".join(
            f"{row['date'][5:]}:{row['sl_cnt']}/{row['n']}({row['roll3_sl_pct']:.0f}%r3)"
            for row in tail_view
        )
        print(f"  Recent Daily Trajectory (Roll3 SL%): {traj}")
    return {"overall": overall_drift, "by_flow": flow_drifts}


def _print_breakdown(title: str, df: pd.DataFrame, col: str) -> None:
    print(f"\n--- {title} ---")
    print(f"{'Bucket':28s} | {'n':>4s} | {'Net R':>8s} | {'PF':>5s} | {'WR%':>5s} | {'SL%':>5s} | {'Exp R':>6s} | {'MedMFE':>6s}")
    print("-" * 86)
    for key, grp in df.groupby(col, dropna=False):
        st = _group_stats(grp)
        med_mfe = float(grp["mfe_r"].median()) if "mfe_r" in grp.columns and len(grp) else 0.0
        lbl = str(key if pd.notna(key) and str(key) != "" else "(none)")[:28]
        print(
            f"{lbl:28s} | {st['n']:4d} | {st['net_r']:+8.2f} | {st['pf']:5.2f} | "
            f"{st['wr_pct']:5.1f} | {st['sl_pct']:5.1f} | {st['exp_r']:+6.3f} | {med_mfe:6.2f}"
        )


def _resolve_manifest(args: argparse.Namespace) -> Path:
    if args.run_backtest:
        out_dir = ROOT / "scratch" / "autopsy_runs"
        out_dir.mkdir(parents=True, exist_ok=True)
        before = {p.resolve() for p in out_dir.glob("run_*.json")}
        eff_flows_arg = args.flows if args.flows else ",".join(_load_ssot_flow_ids())
        cmd = [
            sys.executable,
            str(ROOT / "scripts" / "backtest_live_parity.py"),
            "--symbols",
            args.symbols,
            "--flows",
            eff_flows_arg,
            "--manifest-dir",
            str(out_dir),
        ]
        if args.full:
            cmd.append("--full")
        elif args.since_vn:
            cmd.extend(["--since-vn", args.since_vn])
        else:
            cmd.extend(["--days", str(args.days)])
        proc = subprocess.run(cmd, cwd=str(ROOT), check=False)
        if proc.returncode != 0:
            raise SystemExit(proc.returncode)
        after = [p for p in out_dir.glob("run_*.json") if p.resolve() not in before]
        if not after:
            after = sorted(out_dir.glob("run_*.json"), key=lambda p: p.stat().st_mtime)
        if not after:
            raise FileNotFoundError("Backtest finished without producing a manifest JSON.")
        return sorted(after, key=lambda p: p.stat().st_mtime)[-1]

    if args.manifest:
        p = Path(args.manifest)
        if not p.is_absolute():
            p = (ROOT / p).resolve()
        if not p.exists():
            raise FileNotFoundError(f"Manifest not found: {p}")
        return p

    default_dir = ROOT / "data" / "backtest_runs"
    candidates = sorted(default_dir.glob("run_*.json"), key=lambda x: x.stat().st_mtime) if default_dir.exists() else []
    if not candidates:
        raise FileNotFoundError("No manifest specified and data/backtest_runs has no run_*.json. Pass --manifest or --run-backtest.")
    return candidates[-1]


def main() -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", default=None)
    parser.add_argument("--run-backtest", action="store_true")
    parser.add_argument("--symbols", default="XAUUSDc,BTCUSDc,EURUSDc,USDJPYc,GBPUSDc,USTECc,USOILc")
    parser.add_argument("--flows", default=None)
    parser.add_argument("--days", type=float, default=30.0)
    parser.add_argument("--since-vn", default=None)
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--out-json", default=None)
    args = parser.parse_args()

    manifest_path = _resolve_manifest(args)
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    raw_trades = payload.get("trades") or []
    print(f"=== ENTRY X-RAY AUTOPSY | Manifest: {manifest_path.name} | start_utc={payload.get('start_utc')} ===")
    if not raw_trades:
        print("No trades found in manifest.")
        return 0

    df = pd.DataFrame(raw_trades)
    if args.flows and not args.run_backtest:
        wanted = {f.strip().upper() for f in args.flows.split(",") if f.strip()}
        if wanted:
            df = df[df["flow_id"].astype(str).str.upper().isin(wanted)].reset_index(drop=True)
    if df.empty:
        print("No trades left after flow filter.")
        return 0

    df["entry_utc"] = pd.to_datetime(df["entry_utc"], format="ISO8601", utc=True)
    df["exit_utc"] = pd.to_datetime(df["exit_utc"], format="ISO8601", utc=True)
    df = df.sort_values("entry_utc").reset_index(drop=True)

    open_mask = df["outcome"].astype(str).str.upper() == "OPEN"
    open_cnt = int(open_mask.sum())
    closed = df[~open_mask].reset_index(drop=True)
    if closed.empty:
        print(f"Only OPEN trades present (open={open_cnt}).")
        return 0

    raw_start_ts = pd.Timestamp(payload.get("start_utc") or closed["entry_utc"].min())
    start_utc = raw_start_ts.tz_localize("UTC") if raw_start_ts.tzinfo is None else raw_start_ts.tz_convert("UTC")
    streams = _load_symbol_streams(closed["symbol"].astype(str).unique().tolist(), start_utc)
    roster_ssot = get_flows_roster_ssot(root_dir=ROOT)
    closed = _enrich_excursions(closed, streams)
    closed = _enrich_anti_hunt(closed, streams, roster_ssot["flows"])
    closed["session_utc"] = closed["entry_utc"].apply(_session_bucket)
    tick_exact_ser = closed["tick_exact"].astype(bool) if "tick_exact" in closed.columns else pd.Series(False, index=closed.index)
    closed["price_src"] = np.where(tick_exact_ser, "TICK_EXACT", "OHLC_FALLBACK")
    note_ser = closed["note"] if "note" in closed.columns else pd.Series("", index=closed.index)
    lc_ser = closed["lifecycle_note"] if "lifecycle_note" in closed.columns else pd.Series("", index=closed.index)
    closed["poi_note"] = note_ser.apply(_canonical_note)
    closed["lifecycle_stage"] = lc_ser.apply(_canonical_lifecycle)

    mid_ts = closed["entry_utc"].min() + (closed["entry_utc"].max() - closed["entry_utc"].min()) / 2
    closed["wf_half"] = np.where(closed["entry_utc"] < mid_ts, "Half-1", "Half-2")

    ov = _group_stats(closed)
    print(
        f"CLOSED={ov['n']} (OPEN={open_cnt}) | Net={ov['net_r']:+.2f}R | PF={ov['pf']:.2f} | "
        f"WR={ov['wr_pct']:.1f}% | SL={ov['sl_pct']:.1f}% | Exp={ov['exp_r']:+.3f}R | MaxDD={ov['max_dd_r']:.2f}R"
    )

    sl_df = closed[closed["outcome"].astype(str).str.upper() == "SL"]
    print(f"\n--- SL CAUSAL PATHOLOGY (Total SL = {len(sl_df)}) ---")
    if len(sl_df) > 0:
        counts = sl_df["sl_pathology"].value_counts()
        for bucket in ("STOP_HUNT_INDUCEMENT", "GIVEBACK_OPPOSING_BARRIER", "DEEP_EARLY_ENTRY", "WRONG_BIAS_OR_CHASE", "NO_LOCAL_PRICE_PATH"):
            cnt = int(counts.get(bucket, 0))
            if bucket == "NO_LOCAL_PRICE_PATH" and cnt == 0:
                continue
            pct = cnt / len(sl_df) * 100.0
            sub = sl_df[sl_df["sl_pathology"] == bucket]
            med_mfe = float(sub["mfe_r"].median()) if len(sub) else 0.0
            med_extra = float(sub["post_sl_extra_mae_r"].median()) if len(sub) else 0.0
            print(f"  {bucket:28s}: {cnt:4d} ({pct:5.1f}% of SL) | MedMFE={med_mfe:.2f}R | MedOvershootSL={med_extra:.2f}R")
    else:
        print("  Zero SL trades.")

    wins_df = closed[closed["r_mult"].astype(float) > 0]
    if len(wins_df) > 0:
        q25, q50, q75 = np.percentile(wins_df["mae_r"].to_numpy(dtype=np.float64), [25, 50, 75])
        m50, m75, m90 = np.percentile(closed["mfe_r"].to_numpy(dtype=np.float64), [50, 75, 90])
        print(
            f"\n--- EXCURSION QUANTILES ---\n"
            f"  Winners Heat (MAE_R) : P25={q25:.2f}R | Median={q50:.2f}R | P75={q75:.2f}R\n"
            f"  All Trades Reach(MFE): Median={m50:.2f}R | P75={m75:.2f}R | P90={m90:.2f}R"
        )

    _print_breakdown("PER FLOW", closed, "flow_id")
    sl_drift_report = _print_sl_drift_section(closed)
    anti_hunt_report = _print_anti_hunt_section(closed)
    _print_breakdown("ANTI-HUNT EXPOSURE TIER", closed, "anti_hunt_tier")
    _print_breakdown("BUY vs SELL SYMMETRY", closed, "side")
    _print_breakdown("WALK-FORWARD HALF-1 vs HALF-2", closed, "wf_half")
    _print_breakdown("EXECUTION SOURCE (TICK vs OHLC)", closed, "price_src")
    _print_breakdown("SESSION UTC", closed, "session_utc")
    _print_breakdown("POI / SIGNAL NOTE", closed, "poi_note")
    _print_breakdown("LIFECYCLE EXIT STAGE", closed, "lifecycle_stage")

    if args.out_json:
        from tools.radartrading_ops.file_io import atomic_write_text

        out_p = Path(args.out_json)
        if not out_p.is_absolute():
            out_p = (ROOT / out_p).resolve()
        summary = {
            "manifest": str(manifest_path),
            "overall": ov,
            "sl_drift": sl_drift_report,
            "anti_hunt": anti_hunt_report,
            "sl_pathology_counts": sl_df["sl_pathology"].value_counts().to_dict() if len(sl_df) else {},
            "trades_enriched": json.loads(closed.to_json(orient="records", date_format="iso")),
        }
        atomic_write_text(out_p, json.dumps(summary, indent=2, ensure_ascii=False, default=str))
        print(f"\nSaved JSON autopsy to: {out_p}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
