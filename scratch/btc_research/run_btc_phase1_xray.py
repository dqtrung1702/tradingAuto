from __future__ import annotations

from collections import Counter
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import replace
import json
from pathlib import Path
import sys
import time
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scratch" / "btc_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "btc_research"))

from app.experimental_flows import DEFAULT_BTC_FLOWS, ExperimentalFlowConfig, resolve_effective_flow_configs
import btc_engine as be


def _session_bucket(hr: int) -> str:
    if hr < 6:
        return "asia_00_06"
    if hr < 13:
        return "london_06_13"
    if hr < 20:
        return "ny_13_20"
    return "late_20_24"


_P1_SINGLE: dict[str, Any] = {}


def _init_p1_single(mmap_str: str) -> None:
    be.install_memoizer()
    _P1_SINGLE["env"] = be.attach_btc_env(Path(mmap_str))


def _eval_aug_batch(batch: list[tuple[str, ExperimentalFlowConfig]]) -> list[dict[str, Any]]:
    f_aug, s_aug, nw_aug = _P1_SINGLE["env"]
    out: list[dict[str, Any]] = []
    for label, cfg in batch:
        trs_aug = be.dispatch_btc_cfg(cfg, f_aug, s_aug, nw_aug, be.W_AUG15)
        aug_manifest_path = be.OUT_ROOT / "phase1_manifests" / "aug15" / f"{label}.json"
        be.save_light_manifest(aug_manifest_path, be.W_AUG15, cfg, trs_aug, be.W_END)
        sess_aug: dict[str, list[float]] = {"asia_00_06": [], "london_06_13": [], "ny_13_20": [], "late_20_24": []}
        note_cnt: Counter[str] = Counter()
        for t in trs_aug:
            if t.outcome != "OPEN":
                sess_aug[_session_bucket(int(t.entry_utc.hour))].append(float(t.r_mult))
                note_cnt[str(t.outcome)] += 1
        out.append(
            {
                "label": label,
                "flow_id": cfg.flow_id,
                "poi_kind": cfg.poi_kind,
                "tfs": f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}",
                "aug15_exact": be.summarize_window(trs_aug, be.W_AUG15, be.W_END, s_aug),
                "recent_45d": be.summarize_window(trs_aug, be.W_45D, be.W_END, s_aug),
                "sessions_aug15": {k: {"n": len(v), "net_r": round(sum(v), 2)} for k, v in sess_aug.items()},
                "outcomes_aug15": dict(note_cnt),
                "aug15_trades_sig": [
                    (t.flow_id, t.side, t.entry_utc.isoformat(), round(float(t.r_mult), 4), t.outcome)
                    for t in trs_aug
                ],
            }
        )
    return out


def _eval_1y_batch(batch: list[tuple[str, ExperimentalFlowConfig]]) -> list[dict[str, Any]]:
    f_1y, s_1y, nw_1y = _P1_SINGLE["env"]
    out: list[dict[str, Any]] = []
    for label, cfg in batch:
        trs_1y = be.dispatch_btc_cfg(cfg, f_1y, s_1y, nw_1y, be.W_1Y)
        m1y_manifest_path = be.OUT_ROOT / "phase1_manifests" / "full1y" / f"{label}.json"
        be.save_light_manifest(m1y_manifest_path, be.W_1Y, cfg, trs_1y, be.W_END)
        moos_manifest_path = be.OUT_ROOT / "phase1_manifests" / "oosh1" / f"{label}.json"
        be.save_light_manifest(moos_manifest_path, be.W_1Y, cfg, trs_1y, be.W_OOS26_END)
        sess_1y: dict[str, list[float]] = {"asia_00_06": [], "london_06_13": [], "ny_13_20": [], "late_20_24": []}
        wk_1y: dict[str, list[float]] = {"weekday": [], "weekend": []}
        for t in trs_1y:
            if t.outcome != "OPEN" and t.entry_utc >= be.W_1Y:
                sess_1y[_session_bucket(int(t.entry_utc.hour))].append(float(t.r_mult))
                wk_key = "weekend" if int(t.entry_utc.weekday()) >= 5 else "weekday"
                wk_1y[wk_key].append(float(t.r_mult))
        out.append(
            {
                "label": label,
                "full_1y_2026": be.summarize_window(trs_1y, be.W_1Y, be.W_END, s_1y),
                "oos_h1_2026": be.summarize_window(trs_1y, be.W_1Y, be.W_OOS26_END, s_1y),
                "oos_q1_2026": be.summarize_window(trs_1y, be.W_1Y, be.W_OOS_Q1_END, None),
                "oos_q2_2026": be.summarize_window(trs_1y, be.W_OOS_Q2_START, be.W_OOS26_END, None),
                "sessions_1y": {k: {"n": len(v), "net_r": round(sum(v), 2)} for k, v in sess_1y.items()},
                "week_split_1y": {k: {"n": len(v), "net_r": round(sum(v), 2)} for k, v in wk_1y.items()},
            }
        )
    return out


def main() -> int:
    t0 = time.time()
    cli_manifests = sorted((be.OUT_ROOT / "baseline_aug15").glob("run_*.json"))
    if not cli_manifests:
        raise FileNotFoundError("Missing CLI baseline manifest in scratch/btc_research/baseline_aug15")
    cli_manifest_path = cli_manifests[-1]
    cli_payload = json.loads(cli_manifest_path.read_text(encoding="utf-8"))
    cli_trades = cli_payload.get("trades") or []

    p1_aug_dirs = [p for p in sorted((be.OUT_ROOT / "mmap_cache").glob("p1_aug15_*")) if p.is_dir() and any(p.iterdir())]
    mmap_aug15 = p1_aug_dirs[-1] if p1_aug_dirs else be.export_btc_mmap(be.W_AUG15, "p1_aug15")
    p1_1y_dirs = [p for p in sorted((be.OUT_ROOT / "mmap_cache").glob("p1_1y_*")) if p.is_dir() and any(p.iterdir())]
    mmap_1y = p1_1y_dirs[-1] if p1_1y_dirs else be.export_btc_mmap(be.W_1Y, "p1_1y")
    print(f"[Phase1] Using MmapBundles: aug15={mmap_aug15.name}, 1y={mmap_1y.name}", flush=True)

    eff_map = {c.flow_id: c for c in resolve_effective_flow_configs() if c.flow_id in be.BTC_FLOWS}
    code_map = {c.flow_id: c for c in DEFAULT_BTC_FLOWS if c.flow_id in be.BTC_FLOWS}

    jobs: list[tuple[str, ExperimentalFlowConfig]] = []
    for fid in be.BTC_FLOWS:
        jobs.append((f"{fid}_effective", eff_map[fid]))

    b1_seed = replace(code_map["B1"], live_mode=eff_map["B1"].live_mode)
    jobs.append(("B1_seed_5m1h4h", b1_seed))
    jobs.append(("B1_15m1h4h", replace(b1_seed, trigger_tf="15min")))
    jobs.append(("B1_1h4h1d", replace(b1_seed, trigger_tf="1h", setup_tf="4h", macro_tf="1d")))

    b2_seed = replace(code_map["B2"], live_mode=eff_map["B2"].live_mode)
    jobs.append(("B2_seed_15m1h4h", b2_seed))
    jobs.append(("B2_45m3h6h", replace(b2_seed, trigger_tf="45min", setup_tf="3h", macro_tf="6h")))
    jobs.append(("B2_30m1h4h", replace(b2_seed, trigger_tf="30min", setup_tf="1h", macro_tf="4h")))

    b3_seed = replace(code_map["B3"], live_mode=eff_map["B3"].live_mode)
    jobs.append(("B3_seed_9m20m4h", b3_seed))
    jobs.append(("B3_9m45m4h", replace(b3_seed, setup_tf="45min", macro_tf="4h")))
    jobs.append(("B3_5m15m1h", replace(b3_seed, trigger_tf="5min", setup_tf="15min", macro_tf="1h")))
    jobs.append(("B3_15m1h4h", replace(b3_seed, trigger_tf="15min", setup_tf="1h", macro_tf="4h")))

    b5_seed = replace(code_map["B5"], live_mode=eff_map["B5"].live_mode)
    jobs.append(("B5_seed_15m1h4h", b5_seed))

    b6_seed = replace(code_map["B6"], live_mode=eff_map["B6"].live_mode)
    jobs.append(("B6_seed_15m1h4h", b6_seed))
    jobs.append(("B6_30m1h4h", replace(b6_seed, trigger_tf="30min", setup_tf="1h", macro_tf="4h")))
    jobs.append(("B6_5m15m1h", replace(b6_seed, trigger_tf="5min", setup_tf="15min", macro_tf="1h")))

    b8_seed = replace(code_map["B8"], live_mode=eff_map["B8"].live_mode)
    jobs.append(("B8_seed_5m15m1h", b8_seed))
    jobs.append(("B8_3m9m1h", replace(b8_seed, trigger_tf="3min", setup_tf="9min", macro_tf="1h")))

    b10_code = replace(code_map["B10"], live_mode=eff_map["B10"].live_mode)
    jobs.append(("B10_code_ob10", b10_code))

    batches: list[list[tuple[str, ExperimentalFlowConfig]]] = [[j] for j in jobs]
    results: dict[str, dict[str, Any]] = {}

    print(f"[Phase1-StageA] Evaluating {len(jobs)} configs on Aug15...", flush=True)
    done_a = 0
    with ProcessPoolExecutor(
        max_workers=3,
        initializer=_init_p1_single,
        initargs=(str(mmap_aug15),),
    ) as pool_a:
        futs_a = [pool_a.submit(_eval_aug_batch, b) for b in batches]
        for fut in as_completed(futs_a):
            for r in fut.result():
                done_a += 1
                results[r["label"]] = r
                a0 = r["aug15_exact"]
                print(
                    f"  [StageA {done_a:2d}/{len(jobs)}] {r['label']:18s} ({r['tfs']:13s}) "
                    f"Aug15: n={a0['n']:3d} Net={a0['net_r']:+6.2f}R PF={a0['pf']:4.2f} DD={a0['mdd_r']:5.2f}R ({time.time() - t0:.1f}s)",
                    flush=True,
                )

    print(f"[Phase1-StageB] Evaluating {len(jobs)} configs on Full 1Y-2026 & OOS ({time.time() - t0:.1f}s)...", flush=True)
    with ProcessPoolExecutor(
        max_workers=3,
        initializer=_init_p1_single,
        initargs=(str(mmap_1y),),
    ) as pool_b:
        futs_b = [pool_b.submit(_eval_1y_batch, b) for b in batches]
        for fut in as_completed(futs_b):
            for r1y in fut.result():
                lbl = r1y["label"]
                results[lbl].update(r1y)
                res = results[lbl]
                a = res["aug15_exact"]
                y = res["full_1y_2026"]
                oh1 = res["oos_h1_2026"]
                r45 = res["recent_45d"]
                print(
                    f"  [{lbl:18s}] ({res['tfs']:13s}) | "
                    f"Aug15: n={a['n']:3d} Net={a['net_r']:+6.2f}R PF={a['pf']:4.2f} WR={a['wr_pct']:4.1f}% DD={a['mdd_r']:5.2f}R ({a['sl_drift_status']}) | "
                    f"45d: {r45['net_r']:+5.2f}R | "
                    f"1Y26: n={y['n']:3d} Net={y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:5.2f}R | "
                    f"OOSH1: n={oh1['n']:3d} Net={oh1['net_r']:+6.2f}R PF={oh1['pf']:4.2f}",
                    flush=True,
                )

    parity_checks: dict[str, Any] = {}
    all_parity_ok = True
    for fid in be.BTC_FLOWS:
        cli_f = [
            (t["flow_id"], t["side"], pd.Timestamp(t["entry_utc"]).isoformat(), round(float(t["r_mult"]), 4), t["outcome"])
            for t in cli_trades
            if str(t["flow_id"]).upper() == fid
        ]
        mmap_f = results[f"{fid}_effective"]["aug15_trades_sig"]
        ok = cli_f == mmap_f
        parity_checks[fid] = {"cli_n": len(cli_f), "mmap_n": len(mmap_f), "exact_1to1_match": ok}
        if not ok:
            all_parity_ok = False
            print(f"  [!] PARITY MISMATCH on {fid}: cli={len(cli_f)} vs mmap={len(mmap_f)}", flush=True)

    print(f"[Phase1] 1:1 CLI vs MmapBundle Parity across all 11 BTC flows: {all_parity_ok} ({time.time() - t0:.1f}s)", flush=True)

    out_report = {
        "cli_manifest": str(cli_manifest_path),
        "all_parity_ok": all_parity_ok,
        "parity_checks": parity_checks,
        "results": {k: {kk: vv for kk, vv in v.items() if kk != "aug15_trades_sig"} for k, v in sorted(results.items())},
    }
    be.atomic_write_json(be.OUT_ROOT / "phase1_xray_report.json", out_report)
    if not all_parity_ok:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
