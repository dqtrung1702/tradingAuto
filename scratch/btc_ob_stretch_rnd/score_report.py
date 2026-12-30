from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))
if str(ROOT / "scratch" / "btc_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "btc_research"))

import btc_engine as be
import scripts.backtest_live_parity as btlp
from tools.quant_tournament_harness import evaluate_plateau_series

EXP_DIR = ROOT / "scratch" / "btc_ob_stretch_rnd"


def _load_sim_trades(manifest_path: Path) -> tuple[dict[str, Any], list[btlp.SimTrade]]:
    raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    trs: list[btlp.SimTrade] = []
    for t in raw.get("trades") or []:
        trs.append(
            btlp.SimTrade(
                symbol=str(t["symbol"]),
                flow_id=str(t["flow_id"]),
                entry_utc=pd.Timestamp(t["entry_utc"]).tz_convert("UTC"),
                exit_utc=pd.Timestamp(t["exit_utc"]).tz_convert("UTC"),
                side=str(t["side"]),
                entry=float(t["entry"]),
                sl=float(t["sl"]),
                final_sl=float(t.get("final_sl", t["sl"])),
                tp=float(t["tp"]),
                final_tp=float(t.get("final_tp", t["tp"])),
                exit_px=float(t["exit_px"]),
                risk=float(t["risk"]),
                volume=float(t.get("volume", 0.01)),
                outcome=str(t["outcome"]),
                r_mult=float(t["r_mult"]),
                note=str(t.get("note", "")),
                lifecycle_note=str(t.get("lifecycle_note", "")),
                tick_exact=bool(t.get("tick_exact", True)),
            )
        )
    return raw, trs


def _ab_with_delta(base_p: Path, cand_p: Path, fid: str) -> dict[str, Any]:
    s = be.ab_gate_summary(base_p, cand_p, fid)
    s["delta_net_r"] = s["d_net_r"]
    return s


def main() -> None:
    specs: list[tuple[str, str, str, list[Any]]] = [
        ("B2", "B2_ob_room", "min_opposing_htf_ob_room_r", [0.55, 0.70, 0.80, 0.90, 1.00, 1.15, 1.30]),
        ("B2", "B2_setup_stretch", "max_setup_e21_stretch_atr", [1.30, 1.50, 1.70, 1.90, 2.10, 2.40]),
        ("B2", "B2_combo_ob080_stretch", "max_setup_e21_stretch_atr", [1.50, 1.70, 1.90, 2.10, 2.40]),
        ("B2", "B2_combo_ob090_stretch", "max_setup_e21_stretch_atr", [1.50, 1.70, 1.90, 2.10, 2.40]),
        ("B7", "B7_setup_stretch", "max_setup_e21_stretch_atr", [1.40, 1.60, 1.80, 2.00, 2.20, 2.50]),
        ("B7", "B7_ob_room", "min_opposing_htf_ob_room_r", [0.70, 0.80, 0.90, 1.00, 1.15, 1.30]),
        ("B4", "B4_ob_room", "min_opposing_htf_ob_room_r", [0.45, 0.60, 0.75, 0.90, 1.05, 1.20]),
        ("B4", "B4_setup_stretch", "max_setup_e21_stretch_atr", [1.00, 1.20, 1.40, 1.60, 1.85, 2.10]),
        ("B5", "B5_ob_room", "min_opposing_htf_ob_room_r", [0.55, 0.70, 0.85, 1.00, 1.15]),
    ]

    baselines: dict[str, Any] = {}
    for fid in ("B2", "B4", "B5", "B7"):
        p_aug = EXP_DIR / "baseline" / f"{fid}_aug15.json"
        p_1y = EXP_DIR / "baseline" / f"{fid}_full1y.json"
        _, tr_aug = _load_sim_trades(p_aug)
        _, tr_1y = _load_sim_trades(p_1y)
        baselines[fid] = {
            "aug15": be.summarize_window(tr_aug, be.W_AUG15, be.W_END, None),
            "recent45d": be.summarize_window(tr_aug, be.W_45D, be.W_END, None),
            "full1y": be.summarize_window(tr_1y, be.W_1Y, be.W_END, None),
            "oos_h1": be.summarize_window(tr_1y, be.W_1Y, be.W_OOS26_END, None),
            "oos_q1": be.summarize_window(tr_1y, be.W_1Y, be.W_OOS_Q1_END, None),
            "oos_q2": be.summarize_window(tr_1y, be.W_OOS_Q2_START, be.W_OOS26_END, None),
        }
        b = baselines[fid]
        print(
            f"BASE {fid} | Aug15: n={b['aug15']['n']} Net={b['aug15']['net_r']:+.2f}R PF={b['aug15']['pf']:.2f} DD={b['aug15']['mdd_r']:.2f}R "
            f"| 45d: n={b['recent45d']['n']} Net={b['recent45d']['net_r']:+.2f}R PF={b['recent45d']['pf']:.2f} "
            f"| 1Y: n={b['full1y']['n']} Net={b['full1y']['net_r']:+.2f}R PF={b['full1y']['pf']:.2f} DD={b['full1y']['mdd_r']:.2f}R "
            f"| OOS_H1: n={b['oos_h1']['n']} Net={b['oos_h1']['net_r']:+.2f}R PF={b['oos_h1']['pf']:.2f}"
        )

    series_out: dict[str, Any] = {}
    for fid, sid, pname, vals in specs:
        base_aug = EXP_DIR / "baseline" / f"{fid}_aug15.json"
        base_1y = EXP_DIR / "baseline" / f"{fid}_full1y.json"
        pts_out: list[dict[str, Any]] = []
        plat_aug_in: list[dict[str, Any]] = []
        plat_1y_in: list[dict[str, Any]] = []
        for idx, val in enumerate(vals):
            m_aug = EXP_DIR / "manifests" / "aug15" / fid / f"{sid}_{idx:02d}.json"
            m_1y = EXP_DIR / "manifests" / "full1y" / fid / f"{sid}_{idx:02d}.json"
            _, tr_aug = _load_sim_trades(m_aug)
            _, tr_1y = _load_sim_trades(m_1y)
            ab_a = _ab_with_delta(base_aug, m_aug, fid)
            ab_y = _ab_with_delta(base_1y, m_1y, fid)
            rec = {
                "flow_id": fid,
                "series_id": sid,
                "param_name": pname,
                "param_val": val,
                "idx": idx,
                "manifest_aug15": str(m_aug),
                "manifest_1y": str(m_1y),
                "aug15": be.summarize_window(tr_aug, be.W_AUG15, be.W_END, None),
                "recent45d": be.summarize_window(tr_aug, be.W_45D, be.W_END, None),
                "full1y": be.summarize_window(tr_1y, be.W_1Y, be.W_END, None),
                "oos_h1": be.summarize_window(tr_1y, be.W_1Y, be.W_OOS26_END, None),
                "oos_q1": be.summarize_window(tr_1y, be.W_1Y, be.W_OOS_Q1_END, None),
                "oos_q2": be.summarize_window(tr_1y, be.W_OOS_Q2_START, be.W_OOS26_END, None),
                "ab_aug": ab_a,
                "ab_1y": ab_y,
            }
            pts_out.append(rec)
            plat_aug_in.append({"param_name": pname, "param_value": val, "window_aligned": True, "ab_comparison": ab_a})
            plat_1y_in.append({"param_name": pname, "param_value": val, "window_aligned": True, "ab_comparison": ab_y})

        ev_aug = evaluate_plateau_series(plat_aug_in, min_span=3)
        ev_1y = evaluate_plateau_series(plat_1y_in, min_span=3)
        max_span_aug = max((int(x.get("contiguous_span_len", 0)) for x in ev_aug), default=0)
        max_span_1y = max((int(x.get("contiguous_span_len", 0)) for x in ev_1y), default=0)
        series_out[sid] = {
            "flow_id": fid,
            "param_name": pname,
            "max_span_aug15": max_span_aug,
            "max_span_full1y": max_span_1y,
            "plateau_eval_aug15": ev_aug,
            "plateau_eval_full1y": ev_1y,
            "points": pts_out,
        }
        print(f"\n=== {sid} (span_aug={max_span_aug}, span_1y={max_span_1y}) ===")
        for idx, rec in enumerate(pts_out):
            a = rec["aug15"]
            r45 = rec["recent45d"]
            y = rec["full1y"]
            oh = rec["oos_h1"]
            aba = rec["ab_aug"]
            aby = rec["ab_1y"]
            pa = ev_aug[idx]["verdict"]
            py = ev_1y[idx]["verdict"]
            print(
                f"  val={rec['param_val']} | Aug15: {a['net_r']:+6.2f}R (d={aba['d_net_r']:+5.2f}R) PF={a['pf']:4.2f} DD={a['mdd_r']:4.2f}R "
                f"RejExp={aba['rejected_exp_r']:+6.3f}R ({aba['saved_sl']}SL/{aba['clipped_win']}W) gates={aba['all_gates_passed']} [{pa}] "
                f"| 45d: {r45['net_r']:+5.2f}R PF={r45['pf']:4.2f} "
                f"| 1Y: {y['net_r']:+6.2f}R (d={aby['d_net_r']:+5.2f}R) PF={y['pf']:4.2f} DD={y['mdd_r']:5.2f}R "
                f"RejExp={aby['rejected_exp_r']:+6.3f}R ({aby['saved_sl']}SL/{aby['clipped_win']}W) gates={aby['all_gates_passed']} [{py}] "
                f"| OOS_H1: {oh['net_r']:+6.2f}R PF={oh['pf']:4.2f}"
            )

    out_p = EXP_DIR / "report.json"
    be.atomic_write_json(out_p, {"baselines": baselines, "series": series_out})
    print(f"\nSaved full scored report to {out_p}")


if __name__ == "__main__":
    main()
