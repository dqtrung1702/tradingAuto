from __future__ import annotations

from dataclasses import asdict, replace
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings
from app.effective_config import resolve_effective_config_snapshot
from app.experimental_flows import resolve_effective_flow_configs
from app.flow_storage_identity import resolve_flow_storage_identity
from app.ohlcv_store import ParquetOHLCVStore
from app.sl_drift import compute_rolling_sl_drift
import scripts.backtest_live_parity as blp


def _load_xau_frames(store: ParquetOHLCVStore, tuning_store: ParquetOHLCVStore) -> dict[str, pd.DataFrame]:
    frames: dict[str, pd.DataFrame] = {}
    for tf in ("1min", "3min", "5min", "15min", "1h", "4h"):
        df_main = store.load_frame(tf, "XAUUSDc")
        df_tune = tuning_store.load_frame(tf, "XAUUSDc")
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
        elif not df_tune.empty:
            frames[tf] = df_tune
    return frames


def _compute_ab_row(base_df: pd.DataFrame, cand_df: pd.DataFrame, label: str, param_name: str, param_val: Any) -> dict[str, Any]:
    def _stats(df: pd.DataFrame) -> dict[str, float]:
        if df.empty:
            return {"n": 0, "net_r": 0.0, "pf": 0.0, "wr_pct": 0.0, "sl_pct": 0.0, "mdd_r": 0.0}
        r = df["r_mult"].astype(float)
        gw = float(r[r > 0].sum())
        gl = float(-r[r < 0].sum())
        pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
        eq = r.cumsum()
        mdd = round(float((eq.cummax() - eq).max()), 2)
        oc = df["outcome"].astype(str).str.upper()
        return {
            "n": int(len(df)),
            "net_r": round(float(r.sum()), 2),
            "pf": pf,
            "wr_pct": round(float(oc.isin(["TP", "TRAIL"]).mean() * 100.0), 1),
            "sl_pct": round(float((oc == "SL").mean() * 100.0), 1),
            "mdd_r": mdd,
        }

    bm = _stats(base_df)
    cm = _stats(cand_df)
    mid_ts = base_df["entry_utc"].min() + (base_df["entry_utc"].max() - base_df["entry_utc"].min()) / 2
    b_h1 = _stats(base_df[base_df["entry_utc"] < mid_ts])
    b_h2 = _stats(base_df[base_df["entry_utc"] >= mid_ts])
    c_h1 = _stats(cand_df[cand_df["entry_utc"] < mid_ts]) if not cand_df.empty else _stats(cand_df)
    c_h2 = _stats(cand_df[cand_df["entry_utc"] >= mid_ts]) if not cand_df.empty else _stats(cand_df)

    used_c: set[int] = set()
    removed_idx: list[int] = []
    for b_i, b_row in base_df.iterrows():
        best_c: int | None = None
        best_diff = pd.Timedelta(minutes=16)
        for c_i, c_row in cand_df.iterrows():
            if int(c_i) in used_c or str(c_row["side"]).lower() != str(b_row["side"]).lower():
                continue
            diff = abs(c_row["entry_utc"] - b_row["entry_utc"])
            if diff <= pd.Timedelta(minutes=15) and diff < best_diff:
                best_diff = diff
                best_c = int(c_i)
        if best_c is not None:
            used_c.add(best_c)
        else:
            removed_idx.append(int(b_i))

    rem_df = base_df.loc[removed_idx] if removed_idx else pd.DataFrame()
    rem_oc = rem_df["outcome"].astype(str).str.upper() if not rem_df.empty else pd.Series(dtype=str)
    saved_sl = int((rem_oc == "SL").sum()) if not rem_df.empty else 0
    clipped_win = int(rem_oc.isin(["TP", "TRAIL"]).sum()) if not rem_df.empty else 0
    rej_net_r = round(float(rem_df["r_mult"].sum()), 2) if not rem_df.empty else 0.0
    rej_exp_r = round(float(rem_df["r_mult"].mean()), 3) if not rem_df.empty else 0.0

    b_drift = compute_rolling_sl_drift(base_df, time_key="entry_utc", outcome_key="outcome", include_daily_series=False)
    c_drift = compute_rolling_sl_drift(cand_df, time_key="entry_utc", outcome_key="outcome", include_daily_series=False)

    net_gate = cm["net_r"] > bm["net_r"]
    dd_gate = cm["mdd_r"] <= bm["mdd_r"] + 0.25
    rej_gate = (len(rem_df) > 0) and (rej_exp_r < 0.0)
    h1_ok = (c_h1["net_r"] >= b_h1["net_r"] - 0.5) and (c_h1["net_r"] >= -1.0 or c_h1["net_r"] >= b_h1["net_r"])
    h2_ok = (c_h2["net_r"] >= b_h2["net_r"] - 0.5) and (c_h2["net_r"] >= -1.0 or c_h2["net_r"] >= b_h2["net_r"])
    wf_gate = h1_ok and h2_ok
    drift_ok = (not c_drift["alert"]) or (
        b_drift["alert"] and c_drift["daily_sl_slope_pct_per_day"] <= b_drift["daily_sl_slope_pct_per_day"]
    )
    return {
        "label": label,
        "param_name": param_name,
        "param_val": param_val,
        "n": cm["n"],
        "net_r": cm["net_r"],
        "delta_net_r": round(cm["net_r"] - bm["net_r"], 2),
        "pf": cm["pf"],
        "wr_pct": cm["wr_pct"],
        "sl_pct": cm["sl_pct"],
        "mdd_r": cm["mdd_r"],
        "h1_net_r": c_h1["net_r"],
        "h2_net_r": c_h2["net_r"],
        "removed_n": int(len(rem_df)),
        "saved_sl": saved_sl,
        "clipped_win": clipped_win,
        "rej_net_r": rej_net_r,
        "rej_exp_r": rej_exp_r,
        "drift_status": c_drift["drift_status"],
        "gates": {
            "net_r_improved": net_gate,
            "mdd_not_degraded": dd_gate,
            "rejected_exp_lt_zero": rej_gate,
            "walk_forward_stable": wf_gate,
            "no_new_tail_sl_creep": drift_ok,
            "all_4_point_gates": bool(net_gate and dd_gate and rej_gate and wf_gate and drift_ok),
        },
    }


def main() -> int:
    out_root = ROOT / "scratch" / "agent_alpha" / "x1_ab"
    base_manifests = sorted((out_root / "baseline").glob("run_*.json"))
    if not base_manifests:
        raise FileNotFoundError("Baseline manifest missing in scratch/agent_alpha/x1_ab/baseline/")
    base_manifest_path = base_manifests[-1]
    base_payload = json.loads(base_manifest_path.read_text(encoding="utf-8"))
    start_utc = pd.Timestamp(base_payload["start_utc"])

    base_df = pd.DataFrame(base_payload["trades"])
    base_df = base_df[base_df["flow_id"].astype(str).str.upper() == "X1"].reset_index(drop=True)
    base_df["entry_utc"] = pd.to_datetime(base_df["entry_utc"], format="ISO8601", utc=True)
    base_df["exit_utc"] = pd.to_datetime(base_df["exit_utc"], format="ISO8601", utc=True)
    base_df["r_mult"] = base_df["r_mult"].astype(float)

    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    frames = _load_xau_frames(store, tuning_store)
    stream = blp.SymbolPriceStream("XAUUSDc", frames, start_utc, ROOT / settings.parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "1h", "4h"})
    for tf_req in ("5min", "15min", "1h", "4h"):
        blp._ensure_tf_frame(frames, tf_req)
    news_wins = blp._precompute_news_windows_msc("XAUUSDc")

    base_x1 = next(c for c in resolve_effective_flow_configs() if c.flow_id == "X1")
    eff_snap = resolve_effective_config_snapshot()
    ident = resolve_flow_storage_identity("XAUUSDc", "X1", ROOT / "data")
    storage_ids = [ident.to_manifest()] if ident is not None else []
    cost_model = base_payload.get("cost_model") or {}
    dq_by_sym = base_payload.get("data_quality_by_symbol") or {}

    candidates_spec: list[tuple[str, str, Any, dict[str, Any]]] = [
        ("chase_1.00", "max_chase_atr", 1.00, {"max_chase_atr": 1.00}),
        ("chase_1.25", "max_chase_atr", 1.25, {"max_chase_atr": 1.25}),
        ("chase_1.50", "max_chase_atr", 1.50, {"max_chase_atr": 1.50}),
        ("chase_1.75", "max_chase_atr", 1.75, {"max_chase_atr": 1.75}),
        ("ob_room_0.75", "min_opposing_htf_ob_room_r", 0.75, {"min_opposing_htf_ob_room_r": 0.75}),
        ("ob_room_1.00", "min_opposing_htf_ob_room_r", 1.00, {"min_opposing_htf_ob_room_r": 1.00}),
        ("ob_room_1.25", "min_opposing_htf_ob_room_r", 1.25, {"min_opposing_htf_ob_room_r": 1.25}),
        ("ob_room_1.50", "min_opposing_htf_ob_room_r", 1.50, {"min_opposing_htf_ob_room_r": 1.50}),
        ("ob_room_1.75", "min_opposing_htf_ob_room_r", 1.75, {"min_opposing_htf_ob_room_r": 1.75}),
        ("cnt_e21_0.25", "max_macro_e21_counter_atr", 0.25, {"max_macro_e21_counter_atr": 0.25}),
        ("cnt_e21_0.50", "max_macro_e21_counter_atr", 0.50, {"max_macro_e21_counter_atr": 0.50}),
        ("cnt_e21_0.75", "max_macro_e21_counter_atr", 0.75, {"max_macro_e21_counter_atr": 0.75}),
        ("cnt_e21_1.00", "max_macro_e21_counter_atr", 1.00, {"max_macro_e21_counter_atr": 1.00}),
        ("cnt_e21_1.25", "max_macro_e21_counter_atr", 1.25, {"max_macro_e21_counter_atr": 1.25}),
    ]

    results: list[dict[str, Any]] = []
    ab_script = ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "scripts" / "ab_compare_manifests.py"

    for label, p_name, p_val, patch_kw in candidates_spec:
        cfg = replace(base_x1, **patch_kw)
        cfg_sl_tp_ov = {
            "buffer_cap_atr": cfg.buffer_cap_atr,
            "sl_min_dist": cfg.sl_min_dist,
            "sl_max_dist": cfg.sl_max_dist,
            "max_sl_atr": cfg.max_sl_atr,
            "max_sl_chase_atr": cfg.max_sl_chase_atr,
            "tp_floor_override": cfg.tp_floor,
            "tp_ceiling_override": cfg.tp_ceiling,
        }
        tx = blp.backtest_smc_poi_stack_flow(
            "XAUUSDc",
            "X1",
            cfg.trigger_tf,
            cfg.setup_tf,
            cfg.macro_tf,
            frames,
            stream,
            news_wins,
            start_utc,
            swing_left=cfg.swing_left,
            macro_swing_left=cfg.macro_swing_left,
            disp_mult=cfg.displacement_mult,
            buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr,
            max_chase=cfg.max_chase_atr,
            max_mss_body=cfg.max_mss_body_atr,
            retest_win=cfg.retest_window_bars,
            ob_only=bool(cfg.ob_only),
            composite_poi=bool(cfg.composite_poi),
            enable_fvg_inducement_shield=bool(cfg.enable_fvg_inducement_shield),
            trigger_invalidation=bool(cfg.trigger_invalidation),
            london_ny_only=cfg.london_ny_only,
            asia_weekend_only=cfg.asia_weekend_only,
            session_start_utc=cfg.session_start_utc,
            session_end_utc=cfg.session_end_utc,
            align_setup=cfg.align_setup_bias,
            max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
            live_cent_mode=bool(cfg.live_mode),
            sl_tp_overrides=cfg_sl_tp_ov,
            carry_busy_until=None,
        )
        cand_dir = out_root / "candidates" / label
        for old_f in cand_dir.glob("run_*.json"):
            old_f.unlink()
        manifest = blp.build_backtest_run_manifest(
            cli_args=f"x1_plateau_grid:{label}",
            start_utc=start_utc,
            config_snapshot={"experimental_flows": {"X1": asdict(cfg)}},
            cost_model=cost_model,
            data_quality_by_symbol=dq_by_sym,
            trades=tx,
            portfolio_summary={},
            db_comparison_notes=[],
            effective_config=eff_snap.to_manifest(),
            storage_identities=storage_ids,
        )
        cand_manifest_path = blp.save_backtest_run_manifest(manifest, manifest_dir=cand_dir)

        cand_df = pd.DataFrame(manifest["trades"])
        if not cand_df.empty:
            cand_df["entry_utc"] = pd.to_datetime(cand_df["entry_utc"], format="ISO8601", utc=True)
            cand_df["exit_utc"] = pd.to_datetime(cand_df["exit_utc"], format="ISO8601", utc=True)
            cand_df["r_mult"] = cand_df["r_mult"].astype(float)

        row_res = _compute_ab_row(base_df, cand_df, label, p_name, p_val)
        row_res["manifest_path"] = str(cand_manifest_path.relative_to(ROOT).as_posix())
        proc = subprocess.run(
            [
                sys.executable,
                str(ab_script),
                "--baseline",
                str(base_manifest_path),
                "--candidate",
                str(cand_manifest_path),
                "--flows",
                "X1",
            ],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        (cand_dir / "ab_report.txt").write_text(proc.stdout, encoding="utf-8")
        results.append(row_res)

    by_param: dict[str, list[dict[str, Any]]] = {}
    for r in results:
        by_param.setdefault(r["param_name"], []).append(r)

    for p_name, rows_p in by_param.items():
        streak = 0
        max_streak = 0
        for item in rows_p:
            if item["gates"]["all_4_point_gates"]:
                streak += 1
                max_streak = max(max_streak, streak)
            else:
                streak = 0
        plateau_pass = max_streak >= 3
        for item in rows_p:
            item["gates"]["plateau_ge_3"] = plateau_pass
            item["gates"]["all_5_gates_pass"] = bool(item["gates"]["all_4_point_gates"] and plateau_pass)

    summary_payload = {
        "baseline_manifest": str(base_manifest_path.relative_to(ROOT).as_posix()),
        "start_utc": start_utc.isoformat(),
        "baseline": {
            "n": int(len(base_df)),
            "net_r": round(float(base_df["r_mult"].sum()), 2),
            "pf": 2.48,
            "wr_pct": 55.0,
            "sl_pct": 35.0,
            "mdd_r": 2.00,
        },
        "candidates": results,
    }
    (out_root / "plateau_results.json").write_text(
        json.dumps(summary_payload, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    md_lines = [
        "| Candidate | Param | Value | n | Net R | dNet R | PF | WR% | MaxDD(R) | H1 / H2 Net R | Saved SL / Clipped Win | Rej Exp(R) | SL Drift | 4-Gate | Plateau>=3 | All 5 Gates |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: | ---: | :--- | :---: | :---: | :---: |",
        "| **BASELINE** | `(current)` | `chase=2.0, ob=None, cnt=None` | 20 | **+10.34R** | +0.00R | **2.48** | 55.0% | **2.00R** | +0.33R / +10.00R | 0 / 0 | 0.000R | STABLE | - | - | - |",
    ]
    for r in results:
        g = r["gates"]
        md_lines.append(
            f"| `{r['label']}` | `{r['param_name']}` | `{r['param_val']}` | {r['n']} | "
            f"{r['net_r']:+.2f}R | {r['delta_net_r']:+.2f}R | {r['pf']:.2f} | {r['wr_pct']:.1f}% | {r['mdd_r']:.2f}R | "
            f"{r['h1_net_r']:+.2f}R / {r['h2_net_r']:+.2f}R | {r['saved_sl']} / {r['clipped_win']} | {r['rej_exp_r']:+.3f}R | "
            f"{r['drift_status']} | {'PASS' if g['all_4_point_gates'] else 'FAIL'} | "
            f"{'PASS' if g['plateau_ge_3'] else 'FAIL'} | **{'PASS' if g['all_5_gates_pass'] else 'FAIL'}** |"
        )
    md_out = "\n".join(md_lines) + "\n"
    (out_root / "plateau_results.md").write_text(md_out, encoding="utf-8")
    print(md_out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
