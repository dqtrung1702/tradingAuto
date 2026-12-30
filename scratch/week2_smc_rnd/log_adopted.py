from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]


def main() -> None:
    metrics = json.dumps(
        {
            "X11_SilverBullet_1Y": {
                "baseline_unfiltered_no_raid": {"n": 207, "net_r": -6.91, "pf": 0.94, "mdd_r": 25.6},
                "adopted": {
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
                "plateau_spans": {"disp_mult": 6, "primary_rr": 6},
                "max_overlap_pct": 20.0,
            },
            "B12_OTE_Confluence_1Y": {
                "baseline_wide_pullback": {"n": 147, "net_r": 18.36, "pf": 1.25, "wr_pct": 45.6, "mdd_r": 7.84},
                "adopted": {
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
                "plateau_spans": {"min_leg_atr": 6, "disp_mult": 5, "primary_rr": 6},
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
            "config_change",
            "--flows",
            "X11,B12",
            "--title",
            "Trien khai luong Paper X11 (XAU ICT Silver Bullet) va B12 (BTC OTE 0.62-0.79 + POI Confluence)",
            "--hypothesis",
            "Mo rong danh muc tu 32 len 34 luong ngang hang voi X11 (5m/1h/4h, 03:00-04:30 & 09:30-11:00 NY DST, prior_raid + disp_fvg) va B12 (5m/15m/1h, align_setup=True, min_leg_atr=1.8, OTE 0.618-0.79 n POI) o che do u PAPER co lap",
            "--params-tested",
            "X11 disp_mult[0.30..0.68], rr[1.4..2.0], window_mode, raid_mode; B12 min_leg_atr[1.5..3.0], disp_mult[0.35..0.65], rr[1.45..2.0]",
            "--verdict",
            "ADOPTED",
            "--params-proven",
            "X11: poi_kind=silver_bullet,tf=5min/1h/4h,disp=0.45,buf=0.55,rr=1.60,live_mode=False; B12: poi_kind=ote_confluence,tf=5min/15min/1h,align_setup=True,disp=0.42,buf=0.75,rr=1.60,live_mode=False",
            "--applied",
            "--metrics",
            metrics,
            "--artifacts",
            "scratch/week2_smc_rnd/week2_rnd_report.json,scratch/week2_smc_rnd/manifests/sb_xau_2.json,scratch/week2_smc_rnd/manifests/ote_btc_1.json",
            "--summary",
            "Da trien khai dong bo 1:1 X11 va B12 (PAPER) tren app/smc_strategy.py, app/experimental_flows.py, configs/flows_seed.json, scripts/backtest_live_parity.py, pipeline tuning, monthly audit va Web UI theo duyet cua nguoi dung.",
        ],
        check=True,
    )


if __name__ == "__main__":
    main()
