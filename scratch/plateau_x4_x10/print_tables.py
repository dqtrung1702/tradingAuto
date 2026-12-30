from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REPORT = ROOT / "scratch" / "plateau_x4_x10" / "deep_plateau_report.json"
ALIGNED_REPORT = ROOT / "scratch" / "plateau_x4_x10" / "aligned_plateau_report.json"


def _fmt_pt(pt: dict) -> str:
    return (
        f"  val={pt['val']:<6g} | n={pt['n']:3d} | Net={pt['net_r']:+6.2f}R (d={pt['dnet_r']:+6.2f}R) | "
        f"PF={pt['pf']:4.2f} | WR={pt['wr_pct']:4.1f}% | DD={pt['mdd_r']:5.2f}R (dDD={pt['dmdd_r']:+5.2f}R) | "
        f"H1={pt['h1_net_r']:+6.2f} | H2={pt['h2_net_r']:+6.2f} | 45d={pt['last45d_net_r']:+6.2f} | "
        f"SavedSL/ClipW={pt['saved_sl']}/{pt['clipped_win']} (RejExp={pt['rej_exp_r']:+6.3f}) | "
        f"AddN={pt['added_n']}({pt['added_exp_r']:+6.3f}) | WF={str(pt['wf_ok']):5s} | "
        f"TailOK={str(pt['no_tail_creep']):5s}({pt['drift_status']}) | "
        f"span={pt['span']} {pt['plateau_status']} -> {pt['verdict']}"
    )


def main() -> int:
    if ALIGNED_REPORT.exists():
        ar = json.loads(ALIGNED_REPORT.read_text(encoding="utf-8"))
        lines: list[str] = ["=== 5m_1h_4h ALIGNED FULL ==="]
        for fid in ("X4", "X10"):
            lines.append(f"{fid}: " + json.dumps(ar["aligned_full"][fid]["5m_1h_4h_aligned_anchor"], ensure_ascii=False))
        lines.append("=== YEAR 2026 VARIANTS ===")
        for fid in ("X4", "X10"):
            for lbl, m in ar["year_2026_variants"][fid].items():
                lines.append(f"{fid} {lbl}: " + json.dumps(m, ensure_ascii=False))
        for fid in ("X4", "X10"):
            for tkey in ("3m_9m_1h", "3m_9m_45m"):
                lines.append(
                    f"\n=== ANCHOR ALIGNED {fid} {tkey} ===\n"
                    + json.dumps(ar["aligned_full"][fid][tkey]["anchor_metrics"], ensure_ascii=False)
                )
                for mode in ("vs_cur", "vs_anc"):
                    lines.append(f"\n================ ALIGNED {fid} | {mode} | {tkey} ================")
                    for pname, pts in ar["aligned_full"][fid][tkey][mode].items():
                        lines.append(f"--- {pname} ---")
                        for pt in pts:
                            lines.append(_fmt_pt(pt))
        (ROOT / "scratch" / "plateau_x4_x10" / "formatted_aligned.txt").write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
