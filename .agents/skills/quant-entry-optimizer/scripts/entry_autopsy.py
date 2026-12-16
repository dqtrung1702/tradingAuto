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
from app.ohlcv_store import ParquetOHLCVStore
from app.sl_drift import compute_rolling_sl_drift
from backtest_live_parity import SymbolPriceStream


def _load_symbol_streams(symbols: list[str], start_utc: pd.Timestamp) -> dict[str, SymbolPriceStream]:
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    all_tfs = ("1min", "3min", "5min", "9min", "15min", "30min", "1h", "4h")
    streams: dict[str, SymbolPriceStream] = {}
    for sym in sorted(set(symbols)):
        frames: dict[str, pd.DataFrame] = {}
        for tf in all_tfs:
            df_main = store.load_frame(tf, sym)
            df_tune = tuning_store.load_frame(tf, sym)
            if not df_main.empty and not df_tune.empty:
                merged = pd.concat(
                    [
                        df_tune.assign(datetime=pd.to_datetime(df_tune["datetime"], format="ISO8601", utc=True)),
                        df_main.assign(datetime=pd.to_datetime(df_main["datetime"], format="ISO8601", utc=True)),
                    ],
                    ignore_index=True,
                )
                frames[tf] = (
                    merged.drop_duplicates("datetime", keep="last")
                    .sort_values("datetime", kind="mergesort")
                    .reset_index(drop=True)
                )
            elif not df_main.empty:
                frames[tf] = df_main
            else:
                frames[tf] = df_tune
        streams[sym] = SymbolPriceStream(sym, frames, start_utc, parquet_dir)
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
    r = df["r_mult"].astype(float)
    wins = float(r[r > 0].sum())
    losses = float(-r[r < 0].sum())
    pf = round(wins / losses, 2) if losses > 1e-9 else (99.0 if wins > 0 else 0.0)
    eq = r.cumsum()
    mdd = float((eq.cummax() - eq).max()) if len(eq) else 0.0
    oc = df["outcome"].astype(str).str.upper()
    sl_cnt = int((oc == "SL").sum())
    win_cnt = int(oc.isin(["TP", "TRAIL"]).sum())
    return {
        "n": int(len(df)),
        "net_r": round(float(r.sum()), 2),
        "pf": pf,
        "wr_pct": round(win_cnt / len(df) * 100.0, 1),
        "sl_pct": round(sl_cnt / len(df) * 100.0, 1),
        "exp_r": round(float(r.mean()), 3),
        "max_dd_r": round(mdd, 2),
    }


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
    floor_r = max(0.0, r_mult)
    up = note.upper()
    if "BE1.2R" in up:
        floor_r = max(floor_r, 1.2)
    if "PART50%" in up or "DEFLOCK" in up or "EXT1" in up:
        floor_r = max(floor_r, round(0.85 * tp_rr, 3))
    if "PRENEWS" in up:
        floor_r = max(floor_r, 0.35)
    return floor_r


def _enrich_excursions(trades_df: pd.DataFrame, streams: dict[str, SymbolPriceStream]) -> pd.DataFrame:
    mfe_list: list[float] = []
    mae_list: list[float] = []
    post_1r_list: list[bool] = []
    post_extra_mae_list: list[float] = []
    sl_class_list: list[str] = []

    for row in trades_df.itertuples(index=False):
        sym = str(row.symbol)
        side = str(row.side).lower()
        entry = float(row.entry)
        sl = float(row.sl)
        tp = float(getattr(row, "tp", entry))
        risk = max(float(getattr(row, "risk", 0.0) or abs(entry - sl)), 1e-9)
        tp_rr = abs(tp - entry) / risk if risk > 0 else 1.5
        lc_raw = str(getattr(row, "lifecycle_note", "") or "")
        mfe_floor = _lifecycle_mfe_floor(lc_raw, float(row.r_mult), tp_rr)
        outcome = str(row.outcome).upper()
        en_msc = int(row.entry_utc.timestamp() * 1000)
        ex_msc = int(row.exit_utc.timestamp() * 1000)
        dur_days = max(2, int(np.ceil((ex_msc - en_msc) / 86_400_000.0)) + 2)

        stream = streams.get(sym)
        if stream is None:
            mfe_list.append(round(mfe_floor, 3))
            mae_list.append(1.0 if outcome == "SL" else 0.0)
            post_1r_list.append(False)
            post_extra_mae_list.append(0.0)
            sl_class_list.append("NO_LOCAL_PRICE_PATH" if outcome == "SL" else "")
            continue

        t_arr, bid_arr, ask_arr, _ = stream.slice_after(en_msc - 1000, max_days=dur_days)
        px_arr = bid_arr if side == "buy" else ask_arr

        if len(t_arr) > 0:
            i0 = int(np.searchsorted(t_arr, en_msc, side="left"))
            i1 = int(np.searchsorted(t_arr, ex_msc, side="right"))
            in_px = px_arr[i0:i1]
        else:
            in_px = np.empty(0, dtype=np.float64)

        has_in_path = len(in_px) > 0
        if has_in_path:
            if side == "buy":
                mfe_r = max(mfe_floor, (float(np.max(in_px)) - entry) / risk)
                mae_r = max(0.0, (entry - float(np.min(in_px))) / risk)
            else:
                mfe_r = max(mfe_floor, (entry - float(np.min(in_px))) / risk)
                mae_r = max(0.0, (float(np.max(in_px)) - entry) / risk)
        else:
            mfe_r = mfe_floor
            mae_r = 1.0 if outcome == "SL" else 0.0

        if outcome == "SL":
            mae_r = max(mae_r, 1.0)

        reached_1r = False
        extra_mae = 0.0
        sl_bucket = ""

        if outcome == "SL":
            horizon_12h = ex_msc + 12 * 3_600_000
            if len(t_arr) > 0:
                p0 = int(np.searchsorted(t_arr, ex_msc, side="right"))
                p1 = int(np.searchsorted(t_arr, horizon_12h, side="right"))
                post_px = px_arr[p0:p1]
            else:
                post_px = np.empty(0, dtype=np.float64)

            if not has_in_path and len(post_px) == 0:
                sl_bucket = "NO_LOCAL_PRICE_PATH"
            else:
                if len(post_px) > 0:
                    if side == "buy":
                        hits = np.nonzero(post_px >= entry + 1.0 * risk)[0]
                        if len(hits) > 0:
                            reached_1r = True
                            k = int(hits[0])
                            extra_mae = max(0.0, (sl - float(np.min(post_px[: k + 1]))) / risk)
                        else:
                            extra_mae = max(0.0, (sl - float(np.min(post_px))) / risk)
                    else:
                        hits = np.nonzero(post_px <= entry - 1.0 * risk)[0]
                        if len(hits) > 0:
                            reached_1r = True
                            k = int(hits[0])
                            extra_mae = max(0.0, (float(np.max(post_px[: k + 1])) - sl) / risk)
                        else:
                            extra_mae = max(0.0, (float(np.max(post_px)) - sl) / risk)

                if reached_1r and extra_mae <= 0.75 and mfe_r < 0.65:
                    sl_bucket = "STOP_HUNT_INDUCEMENT"
                elif mfe_r >= 0.65:
                    sl_bucket = "GIVEBACK_OPPOSING_BARRIER"
                elif reached_1r and extra_mae > 0.75:
                    sl_bucket = "DEEP_EARLY_ENTRY"
                else:
                    sl_bucket = "WRONG_BIAS_OR_CHASE"

        mfe_list.append(round(mfe_r, 3))
        mae_list.append(round(mae_r, 3))
        post_1r_list.append(reached_1r)
        post_extra_mae_list.append(round(extra_mae, 3))
        sl_class_list.append(sl_bucket)

    out = trades_df.copy()
    out["mfe_r"] = mfe_list
    out["mae_r"] = mae_list
    out["post_sl_1r_12h"] = post_1r_list
    out["post_sl_extra_mae_r"] = post_extra_mae_list
    out["sl_pathology"] = sl_class_list
    return out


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
        cmd = [
            sys.executable,
            str(ROOT / "scripts" / "backtest_live_parity.py"),
            "--symbols",
            args.symbols,
            "--flows",
            args.flows,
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
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", default=None)
    parser.add_argument("--run-backtest", action="store_true")
    parser.add_argument("--symbols", default="XAUUSDc,BTCUSDc,EURUSDc,USDJPYc,GBPUSDc,USTECc,USOILc")
    parser.add_argument("--flows", default="X1,X2,X3,X4,X5,X6,X7,X8,B1,B2,B3,B4,B5,B6,B7,J1,G1,G2,E1,E2,E3,T1,O1,O2")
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
        if len(wanted) < 24:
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

    start_utc = pd.Timestamp(payload.get("start_utc") or closed["entry_utc"].min()).tz_convert("UTC")
    streams = _load_symbol_streams(closed["symbol"].astype(str).unique().tolist(), start_utc)
    closed = _enrich_excursions(closed, streams)
    closed["session_utc"] = closed["entry_utc"].apply(_session_bucket)
    closed["price_src"] = np.where(closed["tick_exact"].astype(bool), "TICK_EXACT", "OHLC_FALLBACK")
    closed["poi_note"] = closed["note"].apply(_canonical_note)
    closed["lifecycle_stage"] = closed["lifecycle_note"].apply(_canonical_lifecycle)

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
    _print_breakdown("BUY vs SELL SYMMETRY", closed, "side")
    _print_breakdown("WALK-FORWARD HALF-1 vs HALF-2", closed, "wf_half")
    _print_breakdown("EXECUTION SOURCE (TICK vs OHLC)", closed, "price_src")
    _print_breakdown("SESSION UTC", closed, "session_utc")
    _print_breakdown("POI / SIGNAL NOTE", closed, "poi_note")
    _print_breakdown("LIFECYCLE EXIT STAGE", closed, "lifecycle_stage")

    if args.out_json:
        out_p = Path(args.out_json)
        if not out_p.is_absolute():
            out_p = (ROOT / out_p).resolve()
        out_p.parent.mkdir(parents=True, exist_ok=True)
        summary = {
            "manifest": str(manifest_path),
            "overall": ov,
            "sl_drift": sl_drift_report,
            "sl_pathology_counts": sl_df["sl_pathology"].value_counts().to_dict() if len(sl_df) else {},
            "trades_enriched": json.loads(closed.to_json(orient="records", date_format="iso")),
        }
        out_p.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"\nSaved JSON autopsy to: {out_p}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
