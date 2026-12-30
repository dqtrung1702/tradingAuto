from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]


def main() -> None:
    m1 = json.dumps(
        {
            "XAU_SilverBullet_5m1h4h": {
                "unfiltered_no_raid_1y": {"n": 207, "net_r": -6.91, "pf": 0.94, "mdd_r": 25.6},
                "proposed_1y": {
                    "n": 50,
                    "net_r": 17.59,
                    "pf": 1.85,
                    "wr_pct": 56.0,
                    "mdd_r": 4.12,
                    "buy_r": 6.87,
                    "sell_r": 10.72,
                    "h1_r": 4.83,
                    "h2_r": 12.77,
                    "oos25_r": 5.5,
                    "oosh1_r": 6.5,
                    "aug15_r": 11.0,
                    "r45d_r": 3.3,
                },
                "ablation": {"saved_sl": 97, "clipped_win": 56, "rej_exp_r": -0.155},
                "plateau_spans": {"disp": 6, "rr": 6},
                "max_overlap_pct": 20.0,
            },
            "BTC_OTE_5m15m1h": {
                "wide_pullback_1y": {"n": 147, "net_r": 18.36, "pf": 1.25, "wr_pct": 45.6, "mdd_r": 7.84},
                "proposed_disp042_1y": {
                    "n": 24,
                    "net_r": 15.08,
                    "pf": 3.43,
                    "wr_pct": 62.5,
                    "mdd_r": 2.11,
                    "buy_r": 9.55,
                    "sell_r": 5.52,
                    "h1_r": 2.77,
                    "h2_r": 12.3,
                    "oosh1_r": 6.8,
                    "aug15_r": 8.0,
                    "r45d_r": 3.6,
                },
                "ablation": {"saved_sl": 67, "clipped_win": 55, "rej_exp_r": 0.047},
                "plateau_spans": {"leg": 6, "disp": 5, "rr": 6},
                "max_overlap_pct": 18.2,
            },
        }
    )
    subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "research_journal.py"),
            "add",
            "--kind",
            "plateau",
            "--flows",
            "X9,X10,B11",
            "--title",
            "Hoan tat R&D Tuan 2: Chot 2 ung vien thang Plateau XAU Silver Bullet (X11) & BTC OTE+POI (B12)",
            "--hypothesis",
            "XAU Silver Bullet (5m/1h/4h, 03:00-04:30 & 09:30-11:00 NY DST, prior_raid + disp_fvg) va BTC OTE 0.618-0.79 + POI Confluence (5m/15m/1h, align_setup=True) dat ky vong duong ben vung tren 100% Tick-Exact da cua so va trung lenh < 25%",
            "--params-tested",
            "273 runs: SB window_mode/raid_mode/entry_mode/disp_mult[0.30..0.68]/rr[1.4..2.0]; OTE tf/min_leg_atr[1.5..3.0]/disp_mult[0.35..0.65]/rr[1.45..2.0]/ob_room",
            "--verdict",
            "MONITOR",
            "--metrics",
            m1,
            "--artifacts",
            "scratch/week2_smc_rnd/week2_rnd_report.json,scratch/week2_smc_rnd/manifests/sb_xau_2.json,scratch/week2_smc_rnd/manifests/ote_btc_1.json",
            "--summary",
            "XAU Silver Bullet (5m/1h/4h, ldn_nyam_90m, prior_raid, disp=0.45, rr=1.6) vuot 5/5 cong chong overfit (+17.59R 1Y, PF=1.85, DD=4.12R, RejExp=-0.155R, Span 6/6, Overlap<=20%). BTC OTE+POI (5m/15m/1h, align_setup=True, leg=1.8, disp=0.42, rr=1.6) dat PF=3.43, WR=62.5%, DD=2.11R, +15.08R 1Y, Span 5..6, Overlap<=18.2% (nen nhieu so voi wide pullback PF 1.25->3.43, DD 7.84R->2.11R, RejExp=+0.047R). Cho nguoi dung duyet dua vao app/ & Paper.",
        ],
        check=True,
    )

    m2 = json.dumps(
        {
            "SMT_XAU_best_1y": {"n": 21, "net_r": 0.02, "pf": 1.0, "oosh1_r": -1.3, "oos25_r": -3.7, "plateau_spans": [1, 0, 0]},
            "SMT_BTC_range_1y": {"net_r_min": -36.35, "net_r_max": -4.56, "pf_max": 0.88},
            "OTE_XAU_best_1y": {"n": 34, "net_r": -1.21, "pf": 0.94},
            "SB_BTC_ablation": {"rej_exp_r": 0.07, "r45d_r": -1.7},
        }
    )
    subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "research_journal.py"),
            "add",
            "--kind",
            "rnd",
            "--flows",
            "X9,X10,B11",
            "--title",
            "Bac bo Standalone Intermarket SMT Divergence (XAU/BTC), XAU OTE va BTC Silver Bullet prior_raid",
            "--hypothesis",
            "Kiem dinh Standalone SMT Divergence (XAU vs USDX_SYNTH/EURUSDc/GBPUSDc va BTC vs USTECc), OTE tren XAUUSDc, va Silver Bullet prior_raid tren BTCUSDc",
            "--params-tested",
            "SMT XAU 5m/15m & 15m/1h vs USDX_SYNTH/EURUSDc/2of3; SMT BTC vs USTECc NY 13-21Z; OTE XAU 5m/15m/1h & 15m/1h/4h; SB BTC prior_raid",
            "--verdict",
            "REJECTED",
            "--metrics",
            m2,
            "--artifacts",
            "scratch/week2_smc_rnd/week2_rnd_report.json,scratch/week2_smc_rnd/manifests/smt_xau_1.json",
            "--summary",
            "Bac bo Standalone SMT Divergence tren ca XAU (PF<=1.00, Span=0..1, phan ky gia khi USD va Vang cung tang risk-off) va BTC vs USTECc (-4.56R..-36.35R do lech pha crypto/equity); giu SMT lam tin hieu ngu canh trong Boss AI. Bac bo OTE tren XAU (-1.21R..-5.19R do Vang trend hoi nong) va SB prior_raid tren BTC (RejExp=+0.070R, 45d=-1.7R).",
        ],
        check=True,
    )


if __name__ == "__main__":
    main()
