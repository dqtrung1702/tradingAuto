from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = Path(__file__).resolve().parent

ALL_FLOWS = [
    "X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11",
    "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12",
    "G1", "G2", "G4",
    "E1", "E2", "E3",
    "J1",
    "T1",
    "O1", "O2", "O3",
]

SYMBOLS = ["XAUUSDc", "BTCUSDc", "GBPUSDc", "EURUSDc", "USDJPYc", "USTECc", "USOILc"]


def load_json(p: Path) -> Any:
    raw = p.read_bytes()
    for enc in ("utf-8-sig", "utf-16", "utf-8"):
        try:
            return json.loads(raw.decode(enc))
        except Exception:
            continue
    return {}


def fmt_num(v: Any, nd: int = 2, signed: bool = False) -> str:
    if v is None:
        return "-"
    try:
        fv = float(v)
    except Exception:
        return str(v)
    return f"{fv:+.{nd}f}" if signed else f"{fv:.{nd}f}"


def main() -> None:
    master = load_json(OUT_DIR / "compiled_master_34.json")
    raw_intel = load_json(OUT_DIR / "raw_intel.json")
    digest = load_json(OUT_DIR / "agent_bus_digest.json")

    ticks = master.get("parquet_ticks") or {}
    ohlcv_m = master.get("ohlcv_merged_key_tfs") or {}
    flows_m = master.get("flows_master") or {}
    alerts = raw_intel.get("alerts_forensics") or {}

    weak_and_priority_targets = [
        {
            "rank": 1,
            "flow_id": "G2",
            "symbol": "GBPUSDc",
            "mode": "PAPER",
            "category": "NEGATIVE_NET_R_AND_LOW_PF",
            "bt_45d": flows_m["G2"]["bt_45d_latest_ssot"],
            "bt_97d": flows_m["G2"]["bt_full_tick_latest_ssot"],
            "dominant_pathology": "WRONG_BIAS_OR_CHASE (80.0%, 4/5 SL) + GBP 100% SL Cap Hit (0.00185)",
            "already_rejected_do_not_repeat": [
                "1D displacement_mult grid [0.33..0.77] on 45d",
                "1D max_chase_atr grid [0.50..1.20] on 45d",
            ],
            "untested_smc_hypotheses": [
                "Tiered Clear-Path DOL TP + 4H OB/PDH/PDL Hard-Wall Block (tp_mode=tiered_clear_path_dol, never tested on FX)",
                "GBPUSDc SymbolRiskProfile SL ceiling normalization (0.00185 -> [0.00215..0.00245] plateau) to stop clipping structural stops inside London wick noise (jointly with G1)",
                "Breakout candle close-acceptance quality / climax cap (max_mss_body_atr) symmetric BUY/SELL",
            ],
        },
        {
            "rank": 2,
            "flow_id": "B11",
            "symbol": "BTCUSDc",
            "mode": "PAPER",
            "category": "NEGATIVE_90D_HIGH_MAXDD",
            "bt_45d": flows_m["B11"]["bt_45d_latest_ssot"],
            "bt_90d": flows_m["B11"]["bt_full_tick_latest_ssot"],
            "dominant_pathology": "WRONG_BIAS_OR_CHASE (42.6%) + GIVEBACK_OPPOSING_BARRIER (24.1%) + STOP_HUNT_INDUCEMENT (24.1%); MaxDD=12.13R (90d) / 7.11R (45d)",
            "already_rejected_do_not_repeat": [
                "displacement_mult grid (already upgraded 0.55 -> 0.79)",
                "max_chase_atr [1.3..3.7] & max_sl_atr [3.2..4.5]",
                "find_unicorn_zones unmitigated_fvg & max_gap_bars [24..60] (RejExp=+0.164..+0.444R)",
                "Tiered Clear-Path DOL TP (failed 5-pt plateau)",
                "Group-1 Static SL Geometry (G1A1/G1A2/G1B1/G1B2/G1D)",
            ],
            "untested_smc_hypotheses": [
                "HTF Structural Alignment (align_setup_bias=True so 9m Setup matches 1h Macro, eliminating counter-trend 3m Unicorn chop)",
                "Opposing 1H/4H Strong OB Room Gate (min_opposing_htf_ob_room_r in [0.75..1.05R]) or Macro EMA21 Counter-Impulse Shield (max_macro_e21_counter_atr)",
            ],
        },
        {
            "rank": 3,
            "flow_id": "B3",
            "symbol": "BTCUSDc",
            "mode": "LIVE",
            "category": "WEAKEST_LIVE_FLOW_PF_LT_1_15",
            "bt_45d": flows_m["B3"]["bt_45d_latest_ssot"],
            "bt_90d": flows_m["B3"]["bt_full_tick_latest_ssot"],
            "dominant_pathology": "WRONG_BIAS_OR_CHASE (50.0%) + STOP_HUNT_INDUCEMENT (25.0%); 90d PF=1.14 (<1.30), WR=41.7%, MaxDD=6.08R -> DEMOTE_TO_PAPER gate",
            "already_rejected_do_not_repeat": [
                "displacement_mult & max_chase_atr 45d grid",
                "buffer_atr_mult, max_sl_atr=2.6, max_sl_chase_atr, primary_rr=1.36 (failed Prior 28d OOS)",
                "Tiered Clear-Path DOL TP & Group-1 Static SL Geometry",
            ],
            "untested_smc_hypotheses": [
                "Opposing 1H/4H OB Room Gate (min_opposing_htf_ob_room_r in [0.75..1.10R]) + align_setup_bias (15m == 1h) check across 90d & 360d Full-Tick",
                "Governance action: if no filter passes 5/5 gates on 90d+360d, demote B3 LIVE -> PAPER while promoting B2 PAPER -> LIVE",
            ],
        },
        {
            "rank": 4,
            "flow_id": "T1",
            "symbol": "USTECc",
            "mode": "PAPER",
            "category": "45D_CREEPING_SL_AND_REGIME_ATR_DRIFT",
            "bt_45d": flows_m["T1"]["bt_45d_latest_ssot"],
            "bt_97d": flows_m["T1"]["bt_full_tick_latest_ssot"],
            "dominant_pathology": "GIVEBACK_OPPOSING_BARRIER (31.3%) + STOP_HUNT_INDUCEMENT (25.0%); 45d Net=-0.10R, PF=0.99, CREEPING_SL_ALERT; min_dist/Med_ATR15=0.54x",
            "already_rejected_do_not_repeat": [
                "counter_htf_min_macro_stretch_atr [0.75..1.50] (-2.75R on 97d OOS)",
                "min_wick_body_ratio 45d grid",
            ],
            "untested_smc_hypotheses": [
                "USTECc SymbolRiskProfile ATR15 normalization plateau (min_dist [45..60], max_dist [180..245]) to remove 0.54x Med_ATR15 noise clipping",
                "Tiered Clear-Path DOL TP + 1H/4H OB Hard-Wall Block (never tested on USTECc; directly targets 31.3% GIVEBACK_OPPOSING_BARRIER in 06-13 UTC pre-NY session)",
            ],
        },
        {
            "rank": 5,
            "flow_id": "O1",
            "symbol": "USOILc",
            "mode": "PAPER",
            "category": "45D_NEGATIVE_DECAY",
            "bt_45d": flows_m["O1"]["bt_45d_latest_ssot"],
            "bt_97d": flows_m["O1"]["bt_full_tick_latest_ssot"],
            "dominant_pathology": "WRONG_BIAS_OR_CHASE (50.0%) + GIVEBACK_OPPOSING_BARRIER (25.0%); 45d Net=-0.40R, PF=0.90 vs 97d Net=+9.95R, PF=2.21",
            "already_rejected_do_not_repeat": [
                "v_reversal lookback & max_macro_e21_overshoot_atr 45d grid",
            ],
            "untested_smc_hypotheses": [
                "Tiered Clear-Path DOL TP + 4H OB Hard-Wall Block (proven today on sibling v_reversal_breakout flow BTC B4: +6.19R/+9.77R cohort & cured B4 45d -0.17R -> +1.87R)",
            ],
        },
        {
            "rank": 6,
            "flow_id": "X1",
            "symbol": "XAUUSDc",
            "mode": "LIVE",
            "category": "TAIL_CREEPING_SL_AND_LOW_SAMPLE",
            "bt_45d": flows_m["X1"]["bt_45d_latest_ssot"],
            "bt_90d": flows_m["X1"]["bt_full_tick_latest_ssot"],
            "dominant_pathology": "overall 90d PF=5.43 (+8.95R, n=10 < 15) but CREEPING_SL_ALERT on 45d & 90d (H2=-0.41R, Tail SL=66.7%); historical Live 11 trades had 3 DEEP_EARLY_ENTRY + 3 GIVEBACK_OPPOSING_BARRIER",
            "already_rejected_do_not_repeat": [
                "macro EMA21 counter shield e21_shield [0.15..0.50] (Marginal Value -0.60R)",
                "displacement_mult & max_chase_atr 45d grid",
                "Tiered Clear-Path DOL TP & Group-1 Static SL Geometry",
            ],
            "untested_smc_hypotheses": [
                "Opposing 1H/4H Strong OB Room Gate (min_opposing_htf_ob_room_r in [0.75..1.10R]) tested across 90d + 360d Full-Year 2026 Tick-Exact",
                "Governance option: hold X1 in PAPER if user prefers strict n>=15 & 0 CREEPING_SL_ALERT for LIVE capital",
            ],
        },
        {
            "rank": 7,
            "flow_id": "J1",
            "symbol": "USDJPYc",
            "mode": "PAPER",
            "category": "97D_CREEPING_SL_AND_45D_NEGATIVE",
            "bt_45d": flows_m["J1"]["bt_45d_latest_ssot"],
            "bt_97d": flows_m["J1"]["bt_full_tick_latest_ssot"],
            "dominant_pathology": "WRONG_BIAS_OR_CHASE (100% of SLs, 2/2); 45d n=3 Net=-1.19R PF=0.43; 97d n=10 Net=+7.68R PF=4.66 but CREEPING_SL_ALERT",
            "already_rejected_do_not_repeat": [
                "max_macro_adx [19..31] (-5.69R on 97d OOS; 25.0 is saddle optimum)",
                "min_setup_e21_stretch_atr 45d grid",
            ],
            "untested_smc_hypotheses": [
                "4H/D1 Displacement Body-Close Breakout Guard (pause range mean-reversion when 4H closes outside range box with body > 1.2x ATR rather than wick probe, tested on 360d 100% Tick-Exact)",
            ],
        },
        {
            "rank": 8,
            "flow_id": "G1",
            "symbol": "GBPUSDc",
            "mode": "PAPER",
            "category": "97D_CREEPING_SL_STOP_HUNT",
            "bt_45d": flows_m["G1"]["bt_45d_latest_ssot"],
            "bt_97d": flows_m["G1"]["bt_full_tick_latest_ssot"],
            "dominant_pathology": "STOP_HUNT_INDUCEMENT (66.7% of SLs, 2/3) + CREEPING_SL_ALERT on 97d (n=9, +3.54R, PF=2.17) + GBP 100% SL Cap Hit (0.00185)",
            "already_rejected_do_not_repeat": [
                "displacement_mult & max_chase_atr 45d grid",
            ],
            "untested_smc_hypotheses": [
                "GBPUSDc SymbolRiskProfile SL ceiling normalization (0.00185 -> [0.00215..0.00245]) tested on 360d Full-Year 2026 Tick-Exact (jointly with G2)",
            ],
        },
    ]

    graduation_watch = {
        "promote_to_live_ready_on_backtest": [
            {"flow_id": "B2", "mode": "PAPER", "open_pos": 1, "bt_45d_net_r": 13.64, "bt_45d_pf": 1.99, "bt_90d_net_r": 24.08, "bt_90d_pf": 1.93, "note": "Passes 7/7 gates on both 45d and 90d after ob_room=0.87 + Tiered DOL TP; wait for current PAPER position to close."},
            {"flow_id": "E3", "mode": "PAPER", "open_pos": 0, "bt_45d_net_r": 6.07, "bt_45d_pf": 7.07, "bt_97d_net_r": 7.92, "bt_97d_pf": 2.32, "note": "Passes 7/7 gates on 97d (n=16, DD=2.17R, 100% Tick, STABLE) + Paper 30d +7732 USC; verify on 360d 1Y Tick-Exact."},
            {"flow_id": "O2", "mode": "PAPER", "open_pos": 0, "bt_45d_net_r": 4.85, "bt_45d_pf": 3.37, "bt_97d_net_r": 5.51, "bt_97d_pf": 1.78, "note": "Passes 7/7 gates on 97d (n=17, DD=2.03R, 100% Tick, IMPROVING); test Tiered DOL TP first too."},
            {"flow_id": "B12", "mode": "PAPER", "open_pos": 1, "bt_45d_net_r": 4.45, "bt_45d_pf": 5.42, "bt_90d_net_r": 9.70, "bt_90d_pf": 10.64, "note": "Passes 7/7 gates on Full 1Y-2026 (n=24, +15.08R, PF=3.43, DD=2.11R); 90d n=10 < 15."},
        ],
        "demote_or_watch_in_live": [
            {"flow_id": "B3", "mode": "LIVE", "open_pos": 0, "bt_90d_net_r": 1.89, "bt_90d_pf": 1.14, "bt_90d_dd": 6.08, "reason": "90d PF=1.14 < 1.30 (DEMOTE_TO_PAPER on 90d gate)"},
            {"flow_id": "X1", "mode": "LIVE", "open_pos": 0, "bt_90d_net_r": 8.95, "bt_90d_pf": 5.43, "bt_90d_dd": 1.02, "reason": "n=10 < 15 on 90d and CREEPING_SL_ALERT on 45d/90d tail (H2=-0.41R)"},
        ],
        "low_frequency_accumulating_paper": ["E1 (97d n=3)", "G4 (97d n=5)", "B10 (90d n=7)", "B6 (90d n=9, CREEPING_SL_ALERT)", "O3 (97d n=11)", "E2 (97d n=14, +4.48R PF=1.73)"],
    }

    summary_json = {
        "schema": "quant_deep_research_survey/v1",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "read_only_verified": True,
        "recommended_backtest_windows": {
            "full_34_flows_common_tick_window": {
                "days": 97,
                "start_utc": "2026-09-21T00:00:00+00:00",
                "end_utc": "2026-12-28T12:05:00+00:00",
                "rationale": "Maximum window where all 7 symbols (bottlenecked by USTECc & USOILc ticks starting 2026-09-20T22:00Z and 1min bars starting 2026-09-07) achieve 93-100% Tick-Exact parity with >=14d LTF warmup and >=12m HTF warmup.",
            },
            "recent_regime_ab_window": {
                "days": 45,
                "start_utc": "2026-11-13T00:00:00+00:00",
                "rationale": "Fast A/B + Walk-Forward H1/H2 + Tail SL Creep gate (~97% tick-exact across all 34 flows).",
            },
            "deep_1y_full_tick_oos_window_30_flows": {
                "days": 360,
                "start_utc": "2026-01-02T00:00:00+00:00",
                "symbols_covered_100pct_tick": ["XAUUSDc", "BTCUSDc", "GBPUSDc", "EURUSDc", "USDJPYc"],
                "flows_covered_count": 30,
                "rationale": "360+ days continuous Bid/Ask Parquet Ticks (0 gaps > 3d) for X1..X11, B1..B12, G1..G4, E1..E3, J1 to eliminate 45d/97d overfit.",
            },
            "ohlcv_tick_resampling_note": "Secondary raw OHLCV parquets (e.g. GBP/EUR 3m,5m,9m,30m and BTC 30m,2h) have raw file end_utc around 2026-12-18..25, while active TFs (1m,15m,1h,4h,1d) are fresh to 2026-12-28T12:00Z. scripts/backtest_live_parity.py automatically calls _merge_ohlcv_from_ticks for 3m..4h, ensuring 100% up-to-date bars; if building custom MmapBundle, build after tick merge.",
        },
        "data_coverage": {
            "parquet_ticks": ticks,
            "ohlcv_merged_key_tfs": ohlcv_m,
        },
        "ssot_overview": {
            "effective_config_hash": (master.get("roster_ssot_summary") or {}).get("effective_config", {}).get("config_hash"),
            "builder_version": 32,
            "drift_status_all_34": "MATCH (0 CONFIG_DRIFTED)",
            "parity_24h_status": (digest.get("global") or {}).get("parity"),
            "live_flows_count": 18,
            "paper_flows_count": 16,
            "open_positions_total": 6,
            "open_position_locked_flows": {
                "LIVE": ["B4 (#189465545 SELL)", "B7 (#190838668 SELL)"],
                "PAPER": ["B2 (SELL)", "B11 (SELL)", "B12 (SELL)", "G1 (BUY)"],
            },
        },
        "recent_rnd_20261225_20261228": {
            "adopted_today_20261228": [
                {
                    "journal_id": "rj_20261228T081847Z_2c0210",
                    "flows": ["X2", "X7", "X10", "X11", "B2", "B4", "B6"],
                    "feature": "Tiered Clear-Path DOL TP + Independent R:R Gate (>=1.22R) + 4H OB/PMH/PML Hard-Wall Block (<0.85R)",
                    "params_proven": "tp_mode=tiered_clear_path_dol,min_effective_rr=1.22,max_dol_rr_cap=1.90,outward_extra_rr=0.28,dol_front_run_atr=0.11,wall_front_pad_atr=0.15,inward_min_score=2.50,outward_min_score=2.00,hard_wall_min_rr=0.85,block_on_4h_ob_wall=True",
                    "impact": "45d +6.19R (PF 1.88->2.19), 90d +9.77R (PF 1.86->2.10), dMDD -2.17R, cured B4 CREEPING_SL_ALERT",
                },
                {
                    "journal_id": "rj_20261228T081849Z_cdd2ec",
                    "flows": ["X1", "X3", "X4", "X5", "X6", "X8", "X9", "B1", "B3", "B5", "B7", "B8", "B9", "B10", "B11", "B12", "G1", "G2", "G4", "E1", "E2", "E3", "J1", "T1", "O1", "O2", "O3"],
                    "feature": "Schema sync BUILDER_VERSION=32 with tp_mode=legacy_rr (0 behavior change)",
                },
                {
                    "journal_id": "rj_20261228T010102Z_a80dc0",
                    "flows": ["B7"],
                    "feature": "Broken Liquidity S/R Flip ATR SL buffer tightening",
                    "params_proven": "buffer_atr_mult=0.50 (from 0.80, plateau [0.35..0.65])",
                    "impact": "Recent 28d +5.12R (PF 1.07->1.91), Prior 28d OOS +1.46R (PF 2.79->3.16)",
                },
            ],
            "adopted_20261225_20261227": [
                {"journal_id": "rj_20261227T105842Z_42ea64", "flows": ["B11"], "params_proven": "displacement_mult=0.79 (from 0.55, +6.18R 45d / +9.09R 97d)"},
                {"journal_id": "rj_20261227T013156Z_8dc0a6", "flows": ["X6", "B8", "X5"], "params_proven": "find_liquidity_pools PWH/PWL macro_frame preference"},
                {"journal_id": "rj_20261227T012836Z_469ea9", "flows": ["X11"], "params_proven": "find_silver_bullet_zones Monday LDN Asian boundary fix"},
                {"journal_id": "rj_20261227T003057Z_71cac3", "flows": ["B11", "B2"], "params_proven": "backtest setup_df=300 bars + snapshot_pos_at parity fix"},
                {"journal_id": "rj_20261226T113400Z", "flows": ["X11", "B12"], "params_proven": "Deployed X11 (XAU Silver Bullet) & B12 (BTC OTE+POI); X11 later promoted to LIVE"},
                {"journal_id": "rj_20261225T203757Z_2a0ebe", "flows": ["ALL"], "params_proven": "SMCZone.confirmed_at BOS causality + symmetric swing_sweep_div + directional breakout candle"},
                {"journal_id": "rj_20261225T163337Z_86cbb2", "flows": ["B2"], "params_proven": "min_opposing_htf_ob_room_r=0.87 (+13.24R 1Y, +7.39R Aug15)"},
                {"journal_id": "rj_20261225T025432Z_0ffde9 & 247c92", "flows": ["X1", "X6", "B1", "B2", "B3", "B5", "B6", "B8", "B10"], "params_proven": "Restored canonical TFs & B10.min_opposing_htf_ob_room_r=1.0"},
            ],
            "do_not_repeat_rejected_matrix": [
                {"journal_id": "rj_20261228T102510Z_b9ed8e", "on_current_hash": True, "flows": "X1..X11, B1..B12 (23 flows)", "rejected_axes": "Group-1 Static Entry SL Geometry: True MSS Protected Swing 24-bar SL (G1A1 -8.03R 45d/-6.06R 90d), OTE-62% thick zone SL (G1A2 -14.73R/-12.76R), Decoupled Liquidity-Pool Shield SL widening (G1B1/G1B2: only 2/209 SL->TP conversions, dilutes 23 winners), Unswept Inducement Block under SL (G1D -30.80R 90d, RejExp=+0.432R)"},
                {"journal_id": "rj_20261228T081844Z_6f2422", "on_current_hash": True, "flows": "X1,X3,X4,X5,X6,X8,X9, B1,B3,B5,B7,B8,B9,B10,B11,B12 (16 flows)", "rejected_axes": "Tiered Clear-Path DOL TP on these 16 flows (failed 5-pt dual-window plateau) + V1 strict non-clamp SL (-51.74R) + V1b SL de-inflate (-14.04R) + V4_SL pool-shielded SL (-10.58R)"},
                {"journal_id": "rj_20261228T010105Z_5ea2fb & 8ef8f6", "on_current_hash": "equivalent_logic", "flows": "B1..B12", "rejected_axes": "4-Axis ATR SL/TP scalar sweep (288 runs): buffer_atr_mult, max_sl_atr, max_sl_chase_atr, primary_rr (except B7 buf=0.50 already adopted)"},
                {"journal_id": "rj_20261227T105848Z_56f9bf & b1f25d", "on_current_hash": "equivalent_logic", "flows": "ALL 34 flows (408 runs 45d + 120 runs 97d)", "rejected_axes": "Standard 2-axis tuning grids around current centers; specifically B5 counter_htf_min_macro_stretch_atr [1.75..2.25] (-1.18R 97d), T1 counter_htf_min_macro_stretch_atr [0.75..1.50] (-2.75R 97d), J1 max_macro_adx [19..31] (-5.69R 97d), G4 max_chase_atr [2.05..2.55] (-0.46R 97d)"},
                {"journal_id": "rj_20261227T012833Z_ebb1be & de8ead", "on_current_hash": "equivalent_logic", "flows": "B11, X9, X10", "rejected_axes": "find_unicorn_zones unmitigated_fvg & max_gap_bars [24..60] (RejExp>0, crushed X9); find_ict_2022_zones directional_close + unmitigated_fvg (RejExp=+0.650R)"},
                {"journal_id": "rj_20261226T104831Z_c3e843", "on_current_hash": "equivalent_logic", "flows": "XAU, BTC", "rejected_axes": "Standalone Intermarket SMT Divergence, XAU OTE, BTC Silver Bullet prior_raid"},
                {"journal_id": "rj_20261225T163341Z_9791ea", "on_current_hash": "equivalent_logic", "flows": "B2, B4, B5, B7", "rejected_axes": "max_setup_e21_stretch_atr [1.0..2.5] on B2/B4/B7 & changing min_opposing_htf_ob_room_r on B4(0.60)/B5(None)/B7(0.90)"},
            ],
        },
        "alerts_root_cause_forensics": {
            "source_note": "All 3 alerts in agent_bus digest come from data/tuning/monthly_audit_summary.json generated at 2026-12-23T00:29:04Z (cached static monthly file).",
            "UNDERPERFORMING_SYMBOL_BTCUSDc": {
                "audit_window_1123_1223": alerts.get("btc_monthly_audit_window_1123_1223", {}).get("ALL"),
                "rolling_30d_as_of_1228": alerts.get("btc_rolling_30d_as_of_1228", {}).get("ALL"),
                "root_causes": [
                    "Legacy/non-core drag: B2_LEGACY (2 SLs, -192.4 USC, already deleted) + BOSS (1 SL #190850580, -110.0 USC) = -302.4 USC.",
                    "Dec 23-25 unlogged SQLite Timeframe Drift episode (B1,B2,B3,B5,B6,B8 drifted to non-harmonic TFs; fixed 2026-12-25T07:48Z).",
                    "Pre-upgrade live bleeds on B5 (n=9, PF=0.43, -304 USC), B4 (n=3, PF=0.03, -203 USC -> fixed today by Tiered DOL TP), B7 (n=5, PF=0.29, -195 USC -> fixed today by buf=0.50), B1 (n=6, PF=0.46, -192 USC, 3/4 SLs in Asian session), B2 (n=7, PF=0.63, -164 USC -> moved to PAPER + ob_room=0.87 + Tiered DOL TP).",
                    "Current SSOT Backtest reality (Dec 28): BTC 12-flow portfolio is +63.14R (PF=1.86, n=181) on 45d and +110.86R (PF=1.79, n=336) on 90d; only B11 (90d -1.34R PF=0.96) and B3 (90d +1.89R PF=1.14) remain structurally weak.",
                ],
            },
            "DEMOTE_TO_PAPER_ALERT_XAUUSDc_X1": {
                "live_trades_11_summary": {"n": 11, "wr_pct": 22.2, "pf": 0.12, "net_usc": -516.8, "sl_cnt": 7, "date_span": "2026-12-01..2026-12-18"},
                "xray_pathology_breakdown_of_8_losses": {
                    "DEEP_EARLY_ENTRY": 3,
                    "GIVEBACK_OPPOSING_BARRIER": 3,
                    "WRONG_BIAS_OR_CHASE": 2,
                    "STOP_HUNT_INDUCEMENT": 0,
                },
                "root_causes": [
                    "10 of 11 trades were counter-rally SELLs during Dec 1-18 Gold surge (3630 -> 3784), compounded by SQLite TF drift (20m/1h/3h) and pre-BOS SMCZone.formed_at premature retest bug (both fixed 2026-12-25).",
                    "Post-epoch (since 2026-12-25T02:54Z): 0 closed live trades (LIVE_WARMING_UP).",
                    "Residual backtest warning on repaired 5m/1h/4h SSOT: although 45d=+7.25R (PF=4.59, n=9) and 90d=+8.95R (PF=5.43, n=10), X1 still triggers CREEPING_SL_ALERT on both 45d and 90d tails (H1=+7.66R vs H2=-0.41R, Tail SL=66.7%) with n=10 < 15.",
                ],
            },
            "SHIELD_OVERFILTER_CHECK_XAUUSDc": {
                "reported_on_1223": {"blocked": 78, "saved_sl": 5, "missed_win": 73, "net_r": -110.90, "by_trap": {"TRAP_TEST": 71, "weak_doji_vs_impulse": 4, "dead_rollover_session": 3}},
                "cleaned_real_events_audit": alerts.get("shield_xau_1128_1228"),
                "root_causes": [
                    "71 of 78 events in the Dec-23 audit were synthetic unit-test pollution (trap_code=TRAP_TEST, entry=2605/stop=2600 while real Dec-2026 XAU price was ~3650-3780). Simulating BUY @ 2605 on 3650 bars caused instant phantom TP hits on bar+1 for all 71 test rows (-113.61R fake drag)! Those test rows were purged from live_journal.jsonl after rj_20261224T155835Z_9fe590.",
                    "On the 7 REAL XAUUSDc signals (2 on X1, 5 on X5), antitrap_shield SAVED 5 SLs vs MISSED 2 Wins (+2.71R on 5m zero-spread), and SAVED 5 SLs vs MISSED 1 Win (+4.04R) when simulated on X5's true 15min timeframe with $0.25 spread!",
                    "3 audit defects identified in scripts/monthly_strategy_audit.py (lines 475-534): (1) no filter excluding TRAP_TEST / off-market test prices; (2) forces L1 5min trigger_tf onto 15min X5 events with searchsorted bar snapping; (3) zero-spread OHLC single-bar simulation without Partial/Trailing lifecycle.",
                ],
                "verdict": "FALSE ALARM — DO NOT loosen antitrap_shield on XAUUSDc.",
            },
        },
        "weak_flows_and_phase3_hypotheses": weak_and_priority_targets,
        "graduation_and_governance_watch": graduation_watch,
        "flows_master_34": flows_m,
    }

    out_json_path = OUT_DIR / "survey_summary.json"
    out_json_path.write_text(json.dumps(summary_json, ensure_ascii=False, indent=2), encoding="utf-8")

    md = []
    md.append("# HỒ SƠ TÌNH BÁO ĐỊNH LƯỢNG TOÀN DIỆN 34 LUỒNG (`PRE-BACKTEST DEEP RESEARCH SURVEY`)")
    md.append(f"- **Thời điểm khảo sát (UTC):** `{summary_json['generated_at_utc']}` | **Chế độ:** `100% READ-ONLY` trên codebase chính")
    md.append(f"- **Effective Config Hash (`BUILDER_VERSION=32`):** `{summary_json['ssot_overview']['effective_config_hash']}` (`0 CONFIG_DRIFTED`, `0 PARITY_LOCKED`, Parity 24h `PASS 6/6 MATCHED_CLEAN`)")
    md.append("- **Đội hình 34 luồng (7 mã):** `18 LIVE` (`X1..X11`, `B1,B3,B4,B5,B7,B8,B9`) | `16 PAPER` (`B2,B6,B10,B11,B12, G1,G2,G4, E1,E2,E3, J1, T1, O1,O2,O3`) | **`6` vị thế đang `OPEN`** (`LIVE`: `B4, B7`; `PAPER`: `B2, B11, B12, G1`)")
    md.append("")
    md.append("---")
    md.append("")
    md.append("## 1. Độ Phủ Kho Dữ Liệu (`data/ohlcv`, `data/tuning/ohlcv`, `data/parquet_ticks`) & Cửa Sổ Tối Ưu")
    md.append("")
    md.append("### 1.1. Bảng Thống Kê Độ Phủ Tick Parquet & OHLCV Hợp Nhất Của 7 Mã")
    md.append("| Mã (`Symbol`) | Tick Parquet (`start` → `end` UTC) | Số Ngày Tick (`Files` / `Rows` / `MB`) | Khe Hở `>3d` | `1min` OHLCV (`Span` / `Active`) | `3m / 5m / 9m` OHLCV | `15m / 1h / 4h / 1d` OHLCV (`Warmup HTF`) |")
    md.append("|:---:|:---:|:---:|:---:|:---:|:---:|:---:|")
    for sym in SYMBOLS:
        tk = ticks.get(sym) or {}
        om = ohlcv_m.get(sym) or {}
        m1 = om.get("1min") or {}
        m3 = om.get("3min") or {}
        m5 = om.get("5min") or {}
        m9 = om.get("9min") or {}
        m15 = om.get("15min") or {}
        h1 = om.get("1h") or {}
        h4 = om.get("4h") or {}
        d1 = om.get("1d") or {}
        tk_span = f"`{str(tk.get('start_utc',''))[:16]}` → `{str(tk.get('end_utc',''))[:16]}`"
        tk_stat = f"**{tk.get('span_days')}d** (`{tk.get('files')}f` / `{tk.get('rows',0):,}` / `{tk.get('size_mb')} MB`)"
        gaps = "0" if not tk.get("large_gaps_gt3d") else str(len(tk["large_gaps_gt3d"]))
        m1_txt = f"`{m1.get('span_days')}d` (`{m1.get('active_days')}d`, từ `{str(m1.get('start_utc',''))[:10]}`)"
        ltf_txt = f"3m:`{m3.get('span_days')}d` • 5m:`{m5.get('span_days')}d` • 9m:`{m9.get('span_days')}d`"
        htf_txt = f"15m:`{m15.get('span_days')}d` • 1h:`{h1.get('span_days')}d` • 4h:`{h4.get('span_days')}d` • 1d:`{d1.get('span_days')}d`"
        md.append(f"| **{sym}** | {tk_span} | {tk_stat} | `{gaps}` | {m1_txt} | {ltf_txt} | {htf_txt} |")

    md.append("")
    md.append("### 1.2. Ba Cửa Sổ Chuẩn Cho Pha 3 Backtest Deep Research")
    md.append("1. **Cửa sổ Full-Portfolio 34 Luồng Đồng Nhất 100% Tick (`--days 97` / `start_utc = 2026-09-21T00:00:00Z`):**")
    md.append("   - Điểm nghẽn cứng (`bottleneck`) của toàn danh mục nằm ở **`USTECc` và `USOILc`**: Tick Parquet bắt đầu từ `2026-09-20T22:00Z` (`98.59` ngày) và nến `1min` bắt đầu từ `2026-09-07` (`112.2` ngày).")
    md.append("   - Đặt mốc `2026-09-21T00:00:00Z` (`97–98` ngày) giúp **cả 34/34 luồng trên 7 mã đạt `93%–100%` Tick-Exact**, có sẵn `14` ngày warmup `1min` và `>12` tháng warmup cấu trúc `15m/1h/4h/1d`.")
    md.append("2. **Cửa sổ Chế Độ Gần & Sàng Lọc Nhanh A/B (`--days 45` / `start_utc ≈ 2026-11-13T00:00:00Z`):**")
    md.append("   - Chuẩn đối chứng nhanh `Half-1 vs Half-2` và kiểm tra cờ `CREEPING_SL_ALERT` đuôi kỳ (`~97%` Tick-Exact toàn danh mục).")
    md.append("3. **Cửa sổ Kiểm Chứng Chéo Chống Overfit Dài Hạn 1 Năm (`--days 360` / `start_utc = 2026-01-02T00:00:00Z` cho `30/34` luồng):**")
    md.append("   - **5 mã (`XAUUSDc, BTCUSDc, GBPUSDc, EURUSDc, USDJPYc` — phủ `30/34` luồng)** có **trọn vẹn `360.5–361.5` ngày Tick Bid/Ask liên tục từ `01/01/2026` (`0` khe hở `>3d`, tổng `>105 triệu` ticks)**. Bất kỳ ứng viên nào thắng trên `45d + 97d` của 5 mã này nên chạy thêm cổng khóa OOS `Full-1Y 2026` (gồm `H1-2026 Blind OOS`) để triệt tiêu hoàn toàn rủi ro curve-fitting!")
    md.append("4. **Lưu ý Kỹ thuật Quan trọng về `MmapBundle` & Resample OHLCV:**")
    md.append("   - Trong `data/ohlcv`, các khung phụ không được runtime live gọi trực tiếp (như `3m/5m/9m/30m` của `GBPUSDc/EURUSDc`, `30m/45m/2h` của `BTCUSDc`) có `end_utc` file thô dừng ở `18/12–25/12/2026`, trong khi `1min/15min/1h/4h/1d` và `parquet_ticks` tươi mới tới `28/12/2026 12:05 UTC`.")
    md.append("   - `scripts/backtest_live_parity.py` (dòng `5351`) tự động gọi `_merge_ohlcv_from_ticks(...)` bù đầy đủ mọi khung `3min..4h` từ Tick tới phút mới nhất. Khi dựng `MmapBundle` dùng chung cho Pha 3, bắt buộc dựng **sau bước merge tick** để không thiếu nến tuần cuối tháng 12.")
    md.append("")
    md.append("---")
    md.append("")
    md.append("## 2. Ảnh Chụp SSOT Hiện Hành Của 34 Luồng & Cổng `Paper ⇄ Live`")
    md.append("")
    md.append("| Luồng | Mã | Mode | Họ POI | Khung TF (`Trig/Setup/Macro`) | `config_hash` | Mở (`OPEN`) | Live 30d (Kỳ Mới) | Paper 30d (Kỳ Mới) | BT 45d SSOT (`n • NetR • PF • DD`) | BT 90/97d Full-Tick (`n • NetR • PF • WR • DD • Tick%`) | SL Drift (BT 45d / 90-97d) | Cổng BT 90/97d |")
    md.append("|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|")
    for fid in ALL_FLOWS:
        f = flows_m[fid]
        tfs = f["timeframes"] or {}
        tf_s = f"{tfs.get('trigger_tf')}/{tfs.get('setup_tf')}/{tfs.get('macro_tf')}"
        if tfs.get("htf_bias_tf"):
            tf_s += f" ({tfs.get('htf_bias_tf')})"
        l30 = f["live_30d_epoch"] or {}
        p30 = f["paper_30d_epoch"] or {}
        b45 = f["bt_45d_latest_ssot"] or {}
        b90 = f["bt_full_tick_latest_ssot"] or {}
        l_txt = f"{l30.get('n',0)} • PF {fmt_num(l30.get('pf'))} • {fmt_num(l30.get('net_usc'),0,True)}" if l30.get("n", 0) else f"0 (cũ:{f.get('prior_epoch_live_n',0)})"
        p_txt = f"{p30.get('n',0)} • PF {fmt_num(p30.get('pf'))} • {fmt_num(p30.get('net_usc'),0,True)}" if p30.get("n", 0) else f"0 (cũ:{f.get('prior_epoch_paper_n',0)})"
        b45_txt = f"{b45.get('n',0)} • **{fmt_num(b45.get('net_r'),2,True)}R** • {fmt_num(b45.get('pf'))} • DD {fmt_num(b45.get('max_dd_r'))}R"
        b90_txt = f"{b90.get('n',0)} • **{fmt_num(b90.get('net_r'),2,True)}R** • {fmt_num(b90.get('pf'))} • {fmt_num(b90.get('wr_pct'),1)}% • DD {fmt_num(b90.get('max_dd_r'))}R • {fmt_num(b90.get('tick_coverage_pct'),0)}%"
        dr_txt = f"`{b45.get('sl_drift_status')}` / `{b90.get('sl_drift_status')}`"
        op_txt = f"**🔒 {f['open_positions_count']}**" if f["open_positions_count"] > 0 else "0"
        md.append(f"| **{fid}** | `{f['symbol']}` | `{f['mode']}` | `{f['poi_kind']}` | `{tf_s}` | `{f['config_hash']}` | {op_txt} | {l_txt} | {p_txt} | {b45_txt} | {b90_txt} | {dr_txt} | `{b90.get('gate_recommendation')}` |")

    md.append("")
    md.append("> **Ghi chú nguồn Backtest SSOT mới nhất trong bảng trên:** 23 luồng `X1..X11, B1..B12` lấy từ `g0_ssot_baseline_45d` & `g0_ssot_baseline_90d` chạy lúc `2026-12-28 10:01 UTC` (**đã bao gồm** nâng cấp `B11 disp=0.79`, `B7 buf=0.50` và `Tiered Clear-Path DOL TP` trên 7 luồng); 11 luồng `FX/Index/Oil` lấy từ `plateau_45d_all34` & `plateau_97d_all34` ngày `27/12` (khớp 100% logic hiệu lực hiện tại vì `tp_mode=legacy_rr`).")
    md.append("")
    md.append("---")
    md.append("")
    md.append("## 3. Tổng Hợp Lịch Sử R&D Gần Đây (`25–28/12/2026`) & Giải Mã 3 Cảnh Báo Agent Bus")
    md.append("")
    md.append("### 3.1. Các Nâng Cấp Vừa Được `ADOPTED` (Đang Chạy Trong SSOT Hiện Hành)")
    md.append("| Thời điểm UTC | Journal ID | Luồng | Tham số / Tính năng Đã Chứng Minh (`--params-proven`) | Hiệu quả Kiểm Chứng |")
    md.append("|:---:|:---:|:---:|:---|:---|")
    md.append("| `2026-12-28 08:18` | `rj_20261228T081847Z_2c0210` | **`X2, X7, X10, X11, B2, B4, B6`** | `tp_mode=tiered_clear_path_dol, min_effective_rr=1.22, max_dol_rr_cap=1.90, outward_extra_rr=0.28, dol_front_run_atr=0.11, wall_front_pad_atr=0.15, inward_min_score=2.50, outward_min_score=2.00, hard_wall_min_rr=0.85, block_on_4h_ob_wall=True` | 5/5 Gates + Dual-Window Plateau `45d` (`+6.19R`, PF `1.88→2.19`) & `90d` (`+9.77R`, PF `1.86→2.10`, dMDD `-2.17R`); **xóa sạch `CREEPING_SL_ALERT` của `B4`** (`45d -0.17R → +1.87R`, `90d +2.50R → +6.36R`). |")
    md.append("| `2026-12-28 08:18` | `rj_20261228T081849Z_cdd2ec` | `27 luồng còn lại` | Đồng bộ schema `BUILDER_VERSION=32` với `tp_mode=legacy_rr` (`0` thay đổi hành vi) | Neo `config_hash` khớp `MATCH` `34/34` luồng. |")
    md.append("| `2026-12-28 01:01` | `rj_20261228T010102Z_a80dc0` | **`B7`** | `buffer_atr_mult: 0.80 → 0.50` (giữ `sl_min_dist=380.0`, bình nguyên `[0.35..0.65]`) | Recent 28d `+5.12R` (PF `1.07→1.91`), Prior 28d OOS `+1.46R` (PF `2.79→3.16`). |")
    md.append("| `2026-12-27 10:58` | `rj_20261227T105842Z_42ea64` | **`B11`** | `displacement_mult: 0.55 → 0.79` (bình nguyên `[0.63..0.79]`) | 45d `+6.18R` (`-3.64R → +2.54R`, DD `-3.15R`), 97d Full-Tick `+9.09R` (`-6.75R → +2.34R`, DD `-3.85R`). |")
    md.append("| `2026-12-27 00:30..03:21` | `71cac3, 469ea9, 8dc0a6, bd6031` | `B11, B2, X11, X6, B8, X5, BOSS` | `setup_df=300` + `snapshot_pos_at` parity; `X11` Monday Asian boundary; `PWH/PWL` `macro_frame` ưu tiên; Boss AI Package 2 (`min_score=65`, watch cap `<=3`) | Khóa chặt Parity `1:1` (`0 LOGIC_PARITY_ALERT`). |")
    md.append("| `2026-12-25..26` | `0ffde9, 247c92, 86cbb2, 2a0ebe` | `X1, X6, B1..B10, X11, B12` | Khôi phục TF chuẩn `X1(5m/1h/4h), X6(3m/9m/45m), B1..B8`; `B2.min_opposing_htf_ob_room_r=0.87`; `B10.ob_room=1.0`; `SMCZone.confirmed_at` chống retest trước BOS; ra mắt `X11` & `B12` | Xóa rò rỉ look-ahead & khôi phục dương toàn bộ cụm XAU/BTC. |")
    md.append("")
    md.append("### 3.2. Ma Trận `DO-NOT-REPEAT` — Các Giả Thuyết Đã Bị `REJECTED` (Cấm Quét Trùng Lặp Ở Pha 3)")
    md.append("| Journal ID | Khớp `config_hash` hiện tại? | Phạm vi Luồng | Giả thuyết / Trục Tham Số Đã Bị Bác Bỏ & Lý Do Định Lượng |")
    md.append("|:---:|:---:|:---:|:---|")
    md.append("| `rj_20261228T102510Z_b9ed8e` | **CÓ (`100%` khớp 23 hash)** | `X1..X11, B1..B12` | **Toàn bộ Nhóm 1 Hình học SL tĩnh tại Entry:** (a) `G1A1` mở cửa sổ SL theo True MSS Protected Swing 24 nến (`-8.03R` 45d / `-6.06R` 90d); (b) `G1A2` neo OTE-62% vùng dày (`-14.73R` / `-12.76R`); (c) `G1B1/G1B2` bọc SL qua resting liquidity pool `reach<=0.32ATR` (chỉ cứu thật `2/209` SL nhưng pha loãng R của `23` lệnh thắng và lỡ `2` lệnh TP kế tiếp); (d) `G1D` chặn lệnh có inducement pool dưới SL (`-30.80R` 90d, `RejExp=+0.432R`). |")
    md.append("| `rj_20261228T081844Z_6f2422` | **CÓ (`100%` khớp 16 hash)** | `16 luồng XAU+BTC ngoài 7 winners` | **`Tiered Clear-Path DOL TP` trên 16 luồng XAU+BTC còn lại** (`X1,X3,X4,X5,X6,X8,X9, B1,B3,B5,B7,B8,B9,B10,B11,B12` không đạt bình nguyên `>=3/5` điểm trên `45d+90d`) + `V1` bỏ trần SL (`-51.74R`) + `V1b` thu hẹp SL (`-14.04R`) + `V4_SL` nới SL bọc pool (`-10.58R`). *(Lưu ý: `Tiered DOL TP` **CHƯA** từng được thử trên 11 luồng FX/Index/Oil!)* |")
    md.append("| `rj_20261228T010105Z_5ea2fb` | Khớp logic lõi (`legacy_rr`) | `B1..B12` | **Quét 4 trục hệ số ATR SL/TP (`288` runs 28d + `60` runs OOS):** `buffer_atr_mult`, `max_sl_atr`, `max_sl_chase_atr`, `primary_rr` trên BTC đã vét cạn (`B1` nới SL `-1.35R` OOS; `B2` `max_sl_atr=2.1` `-4.94R` OOS; `B3` `rr=1.36` `-0.80R` OOS; `B4` `buf=0.51` `-2.24R` OOS; `B11` `max_sl_atr=3.4` `-0.55R` OOS). |")
    md.append("| `rj_20261227T105848Z_56f9bf` & `b1f25d` | Khớp logic lõi | `Toàn bộ 34 luồng` (`408` runs 45d + `120` runs 97d) | **Quét 2 trục tham số chuẩn quanh tâm hiện hành:** Đặc biệt bác bỏ trên 97d OOS: `B5 counter_htf_min_macro_stretch_atr=[1.75..2.25]` (`-1.18R`), `T1 counter_htf_min_macro_stretch_atr=[0.75..1.50]` (`-2.75R`), `J1 max_macro_adx=[19..31]` (`adx<25` lỗ `-5.69R`), `G4 max_chase_atr=[2.05..2.55]` (`-0.46R`). |")
    md.append("| `rj_20261227T012833Z_ebb1be` & `de8ead` | Khớp logic lõi | `B11, X9, X10` | Sửa `find_unicorn_zones` lọc `unmitigated_fvg` & `max_gap_bars=[24..60]` (`RejExp=+0.164..+0.444R`, phá hủy `X9` từ `+14.32R` xuống `+0.83R`); sửa `find_ict_2022_zones` `directional_close + unmitigated_fvg` trên `X10` (`RejExp=+0.650R`). |")
    md.append("| `rj_20261225T163341Z_9791ea` & `c3e843` | Khớp logic lõi | `B2, B4, B5, B7, XAU, BTC` | `max_setup_e21_stretch_atr=[1.0..2.5]` trên `B2/B4/B7` (`RejExp > 0`); đổi `min_opposing_htf_ob_room_r` trên `B4/B5/B7`; chiến lược độc lập `SMT Divergence`, `XAU OTE`, `BTC Silver Bullet`. |")
    md.append("")
    md.append("### 3.3. Giải Mã Nguyên Nhân Gốc Của 3 Cảnh Báo Trên Agent Bus Digest")
    md.append("> **Phát hiện Hạ tầng Cốt lõi:** Cả 3 cờ trong `monthly_flags` của `agent_bus.py digest` đều được nạp tĩnh từ `data/tuning/monthly_audit_summary.json` sinh lúc **`2026-12-23T00:29:04Z`** (`5.5` ngày trước — trước hàng loạt bản vá ngày `25–28/12`). Dưới đây là đối chiếu xuyên suốt giữa cửa sổ `23/11–23/12`, cửa sổ trượt 30 ngày thực tế `28/11–28/12` trên SQLite, và Backtest SSOT ngày `28/12`:")
    md.append("")
    md.append("#### (A) `UNDERPERFORMING_SYMBOL — BTCUSDc` (`27` lệnh Auto, `PF=0.76`, `-307 USC` tại 23/12; `43` lệnh, `PF=0.61`, `-958 USC` trượt 30d tới 28/12)")
    md.append("- **Bóc tách thủ phạm thực tế trên SQLite Live (`paper_trading.sqlite3`):**")
    md.append("  1. **Lệnh Legacy đã xóa & Luồng ngoài 12 luồng chuẩn (`-302.4 USC`):** `B2_LEGACY` (`2` SL = `-192.4 USC`, đã gỡ bỏ) + `BOSS` (`1` SL `#190850580` ngày 28/12 = `-110.0 USC`).")
    md.append("  2. **Sự cố lệch khung thời gian không nhật ký trên SQLite (`23–25/12`, đã vá tại `rj_20261225T074809Z_4c8b1f`):** Nhiều lệnh thua mở khi SQLite bị trôi sang TF phi điều hòa (`B5 20m/1h/4h`, `B8 3m/9m/45m`, `B2 45m/3h/12h`, `B1 1h/4h/1d`).")
    md.append("  3. **5 luồng kéo tụt PF trước khi được nâng cấp (`28/11–28/12`):** `B5` (`n=9, PF=0.43, -304 USC`), `B4` (`n=3, PF=0.03, -203 USC`), `B7` (`n=5, PF=0.29, -195 USC`), `B1` (`n=6, PF=0.46, -192 USC` — `3/4` lệnh SL rơi vào Phiên Á thanh khoản mỏng), `B2` (`n=7, PF=0.63, -164 USC`). Ngược lại `B3` (`+132 USC`), `B11` (`+182 USC`), `B8` (`+112 USC`) dương trên Live.")
    md.append("- **Đối chiếu Backtest SSOT Hiện hành (`28/12` sau khi vá TF + `B2 ob_room=0.87` + `B7 buf=0.50` + `Tiered DOL TP` cho `B2,B4,B6` + `B11 disp=0.79`):**")
    md.append("  - Toàn bộ 12 luồng BTC đạt **`+63.14R` (`PF=1.86`, `WR=55.8%`, `n=181`) trên `45d`** và **`+110.86R` (`PF=1.79`, `n=336`) trên `90d`**.")
    md.append("  - Trong cấu hình hiện tại, `B2` (`+24.08R` 90d, đã chuyển sang `PAPER`), `B7` (`+19.70R`), `B9` (`+16.05R`), `B5` (`+12.29R`), `B1` (`+9.89R`), `B12` (`+9.70R`), `B4` (`+6.36R`, hết `CREEPING_SL`) đều khỏe mạnh; **chỉ còn `B11` (`90d Net=-1.34R, PF=0.96, MaxDD=12.13R`) và `B3` (`90d Net=+1.89R, PF=1.14, MaxDD=6.08R`) thực sự yếu cần can thiệp ở Pha 3.**")
    md.append("")
    md.append("#### (B) `DEMOTE_TO_PAPER_ALERT — XAUUSDc X1` (`11` lệnh Live, `WR=22.2%`, `PF=0.12`, `Net=-517 USC`, `SL%=64%`)")
    md.append("- **Giải phẫu X-Quang 11 lệnh Live thực tế (`01/12–18/12/2026`):**")
    md.append("  - `10/11` lệnh là lệnh **`SELL` cản đà tăng** khi Vàng bứt phá từ `3630` lên `3784`. Kết quả: `1` Trailing Win (`+61.6 USC`), `1` BE (`+5.4 USC`), `1` Manual hòa (`0 USC`), `1` Manual cắt nhẹ (`-2.9 USC`, sau khi đã có `MFE=+1.45R`), và `7` SL gốc (`-60.5 .. -97.6 USC`).")
    md.append("  - Phân loại nhân quả 8 lệnh âm: **`3` `DEEP_EARLY_ENTRY`** (giá vượt lố SL `1.43R–5.75R` lên OB cao hơn rồi mới sập mạnh `+1.74R..+4.65R`), **`3` `GIVEBACK_OPPOSING_BARRIER`** (`MFE` đạt `+0.67R, +0.71R, +1.45R` nhưng đập cản đối diện quay đầu trước ngưỡng khóa lãi), **`2` `WRONG_BIAS_OR_CHASE`** (`MFE < 0.50R`), và **`0` `STOP_HUNT_INDUCEMENT`**.")
    md.append("- **Nguyên nhân gốc & Trạng thái hiện tại:**")
    md.append("  - Cụm thua này xảy ra **trước** 2 bản vá bước ngoặt ngày `25/12`: (1) Vá lỗi `SMCZone.confirmed_at` chặn đếm nhầm retest OB trước khi nến BOS đóng cửa xác nhận (`rj_20261225T203757Z_2a0ebe`); (2) Khôi phục `X1` khỏi cấu hình trôi `20m/1h/3h` (`-5.22R` 1Y) về `5m/1h/4h` (`+11.00R` 1Y, `rj_20261225T025432Z_0ffde9`). Từ mốc Epoch mới `25/12 02:54 UTC`, `X1` có `0` lệnh đóng (`LIVE_WARMING_UP`).")
    md.append("  - **Cảnh báo rủi ro còn tồn tại:** Dù trên SSOT mới `X1` đạt `+7.25R` (`PF=4.59, n=9`) ở `45d` và `+8.95R` (`PF=5.43, n=10`) ở `90d`, cả hai cửa sổ vẫn phát cờ **`CREEPING_SL_ALERT` ở đuôi cuối tháng 12 (`H1=+7.66R` vs `H2=-0.41R`, `2/3` lệnh cuối dính SL)** và tần suất mẫu thấp (`n=10 < 15`). Cần kiểm định khiên `min_opposing_htf_ob_room_r` cho `X1` trên `360d` hoặc cân nhắc hạ tạm `X1` về `PAPER` nếu người dùng ưu tiên an toàn tuyệt đối.")
    md.append("")
    md.append("#### (C) `SHIELD_OVERFILTER_CHECK — XAUUSDc` (\"Chặn `78` tín hiệu, hiệu quả ròng `-110.90R`, cứu `5` SL < bỏ lỡ `73` Win\")")
    md.append("- **Kết luận Truy vết: `100%` BÁO ĐỘNG GIẢ DO RÁC UNIT TEST `TRAP_TEST` + SAI LỆCH PHƯƠNG PHÁP ĐO COUNTERFACTUAL — TUYỆT ĐỐI KHÔNG NỚI KHIÊN `antitrap_shield`!**")
    md.append("  1. **Thủ phạm tạo ra con số `78` tín hiệu & `-110.90R`:** Tại thời điểm chạy báo cáo tháng ngày `23/12`, file `data/tuning/live_journal.jsonl` bị lọt **`71` dòng log giả lập từ unit test** mang mã `trap_code = \"TRAP_TEST\"` (`flow=\"X1\"`, giá giả `entry=2605, stop=2600` trong khi giá `XAUUSDc` thực tế tháng 11–12/2026 là `3620–3780`!). Khi `scripts/monthly_strategy_audit.py` gọi `simulate_trade` cho lệnh `BUY @ 2605` trên nến thật giá `3650`, ngay cây nến `idx_b + 1` có `high ≈ 3650 >= tp_price (2613)` nên **cả `71/71` bản ghi test đều bị chấm thành `WIN` bị bỏ lỡ (`-113.61R`)**! Các dòng rác `TRAP_TEST` này đã được dọn khỏi `live_journal.jsonl` sau `rj_20261224T155835Z_9fe590`.")
    md.append("  2. **Hiệu quả thực chiến thật sự của `antitrap_shield` trên `XAUUSDc` (`7` tín hiệu thật):** Chỉ có đúng **`7` tín hiệu thật** bị chặn (`X1`: `1` `weak_doji_vs_impulse` + `1` `dead_rollover_session`; `X5`: `3` `weak_doji_vs_impulse` + `2` `dead_rollover_session`). Khiên **CỨU ĐƯỢC `5` LỆNH SL, chỉ lỡ `2` lệnh thắng (`Net = +2.71R` theo sim 5m không spread)**; và nếu mô phỏng đúng trên khung `15min` thực tế của `X5` kèm `spread = $0.25`, lệnh `X5 SELL 2026-12-14T12:45Z` thực chất bị đá **Break-Even (`+0.051R`)** chứ không ăn TP, nâng hiệu quả thực sự của khiên lên **Cứu `5` SL / Lỡ `1` Win = `+4.04R` (Dương mạnh!)**.")
    md.append("  3. **Ba khiếm khuyết trong `scripts/monthly_strategy_audit.py` (dòng `475–534`) cần ghi nhận cho đội Code:** (i) Chưa lọc bỏ `trap_code == \"TRAP_TEST\"` hoặc kiểm tra độ lệch `|entry - bar_close|`; (ii) Ép mọi sự kiện của mã dùng chung `lp[\"trigger_tf\"]` của L1 (`5min`) kèm `searchsorted(b_utc)` làm các tín hiệu `15min` của `X5` bị mô phỏng sai khung và sai `max_hold`; (iii) Gọi `simulate_trade` với `spread=0.0, slippage=0.0` trên nến OHLC đơn lẻ (thiên vị ảo cho chiều `missed_win`).")
    md.append("")
    md.append("---")
    md.append("")
    md.append("## 4. Top Các Luồng Yếu Nhất & Giả Thuyết Cải Tiến SMC Tiềm Năng Cho Pha 3 (Chưa Bị `REJECTED`)")
    md.append("")
    md.append("Mọi giả thuyết dưới đây đều đã đối chiếu chéo với Mục `3.2` (cam kết **0 trùng lặp** với các trục đã `REJECTED`) và thỏa mãn đủ **4 tiêu chí First-Principles SMC** (`AGENTS.md` Mục `2.1`: vi cấu trúc dòng tiền tổ chức, phân biệt `Wick ≠ Body Close`, không tạo điểm mù *Double-Sweep*, đối xứng `BUY ↔ SELL`):")
    md.append("")
    md.append("| Hạng | Luồng (`Mode`) | Triệu chứng Định lượng (`BT 45d` & `BT 90/97d`) | Bệnh lý SL Chủ Đạo (`X-Ray`) | Giả thuyết SMC Mới Tinh & Sạch Cho Pha 3 (`Chưa REJECTED`) |")
    md.append("|:---:|:---:|:---|:---|:---|")
    for item in weak_and_priority_targets:
        b45 = item["bt_45d"]
        b9x = item.get("bt_90d") or item.get("bt_97d") or {}
        symp = (
            f"45d: `n={b45.get('n')}`, **{fmt_num(b45.get('net_r'),2,True)}R**, PF `{fmt_num(b45.get('pf'))}`, DD `{fmt_num(b45.get('max_dd_r'))}R` (`{b45.get('sl_drift_status')}`)<br>"
            f"90/97d: `n={b9x.get('n')}`, **{fmt_num(b9x.get('net_r'),2,True)}R**, PF `{fmt_num(b9x.get('pf'))}`, DD `{fmt_num(b9x.get('max_dd_r'))}R` (`{b9x.get('sl_drift_status')}`)"
        )
        hyps = "<br>".join(f"• {h}" for h in item["untested_smc_hypotheses"])
        md.append(f"| **#{item['rank']}** | **`{item['flow_id']}`** (`{item['symbol']}`, `{item['mode']}`) | {symp} | {item['dominant_pathology']} | {hyps} |")

    md.append("")
    md.append("### 4.1. Danh Sách Cơ Hội Quản Trị Danh Mục (`Paper ⇄ Live` Graduation & Governance)")
    md.append("- **4 Luồng `PAPER` Đã Đạt Chuẩn Backtest Cao (Ứng viên Thăng hạng hoặc Thử nghiệm Mở rộng DOL TP):**")
    md.append("  1. **`BTCUSDc B2` (`PAPER`, đang mở `1` vị thế Paper):** Sau khi áp dụng `min_opposing_htf_ob_room_r=0.87` + `Tiered Clear-Path DOL TP`, đạt **`+13.64R` (`PF=1.99, n=34, DD=4.28R`) trên `45d`** và **`+24.08R` (`PF=1.93, n=63, DD=4.28R, STABLE`) trên `90d`** — vượt `7/7` cổng `PROMOTE_TO_LIVE`.")
    md.append("  2. **`EURUSDc E3` (`PAPER`, `0` vị thế mở):** `45d +6.07R (PF=7.07)` | `97d +7.92R (PF=2.32, n=16, DD=2.17R, 100% Tick, STABLE)` | Paper cô lập 30d `n=4, WR=75%, PF=1.64, +7732 USC` — kiểm chứng thêm `Full-1Y 360d Tick` là đủ điều kiện xét `PROMOTE_TO_LIVE`.")
    md.append("  3. **`USOILc O2` (`PAPER`, `0` vị thế mở):** `45d +4.85R (PF=3.37)` | `97d +5.51R (PF=1.78, n=17, DD=2.03R, 100% Tick, IMPROVING)` — có `42.9%` SL là `GIVEBACK_OPPOSING_BARRIER`, rất hợp để thử thêm `Tiered Clear-Path DOL TP` cùng đợt với `O1, G2, E2, T1`.")
    md.append("  4. **`BTCUSDc B12` (`PAPER`, đang mở `1` vị thế Paper):** `45d +4.45R (PF=5.42)` | `90d +9.70R (PF=10.64, n=10, DD=1.01R)` | `Full-1Y 2026 +15.08R (PF=3.43, n=24, DD=2.11R)` — chất lượng tín hiệu cao nhất hệ thống, chỉ đang tích lũy thêm mẫu thực tế.")
    md.append("- **2 Luồng `LIVE` Cần Chốt Phán Quyết Bảo Vệ Vốn Ở Pha 3:**")
    md.append("  1. **`BTCUSDc B3` (`LIVE`, `0` vị thế mở):** `90d PF=1.14 < 1.30, WR=41.7%, MaxDD=6.08R` (chạm `DEMOTE_TO_PAPER` trên cổng backtest `90d`). Nếu khiên `min_opposing_htf_ob_room_r` / `align_setup_bias` không nâng được `PF >= 1.30` bền vững trên `90d + 360d`, khuyến nghị hoán đổi hạ `B3` về `PAPER` và nâng `B2` lên `LIVE`.")
    md.append("  2. **`XAUUSDc X1` (`LIVE`, `0` vị thế mở):** Theo dõi sát cờ `CREEPING_SL_ALERT` đuôi kỳ (`H2 = -0.41R`, `n=10 < 15`).")
    md.append("")
    md.append("---")
    md.append("")
    md.append("## 5. Kế Hoạch Hành Động Đề Xuất Ngay Khi Alpha / Beta / Gamma Vá Xong Code")
    md.append("1. **Bước 1 (Dựng `MmapBundle` Chuẩn 2 Cửa Sổ Sau Khi Vá Code):** Chạy baseline sạch toàn bộ `34` luồng trên `--days 97` (`2026-09-21`) và `--days 45` (`2026-11-13`), cộng thêm `--days 360` (`2026-01-02`) cho các ứng viên thuộc 5 mã có Full-Year Tick.")
    md.append("2. **Bước 2 (3 Gói Thử Nghiệm A/B + Plateau Có Xác Suất Thắng Cao Nhất & 0 Trùng Lặp):**")
    md.append("   - **Gói A (`FX / Oil / Index Tiered Clear-Path DOL TP`):** Mở rộng kiểm định `tp_mode=tiered_clear_path_dol` (vừa thắng lớn hôm nay trên `X2,X7,X10,X11,B2,B4,B6`) sang **`O1, O2, G2, E2, T1`** — nhắm thẳng vào bệnh `GIVEBACK_OPPOSING_BARRIER` và `WRONG_BIAS_OR_CHASE` đâm tường `4H OB`.")
    md.append("   - **Gói B (`Unicorn & Breaker HTF Alignment / Opposing OB Room`):** Kiểm định bình nguyên `align_setup_bias=True` và `min_opposing_htf_ob_room_r` (`[0.70, 0.80, 0.90, 1.00, 1.10]`) cho **`B11`, `B3`, `X1`** trên `45d + 97d + 360d`.")
    md.append("   - **Gói C (`Volatility Regime Bounds Calibration`):** Kiểm định bình nguyên chuẩn hóa `SymbolRiskProfile` theo `ATR_15m` cho **`USTECc` (`T1`)** và **`GBPUSDc` (`G1, G2`)** để gỡ nút thắt `min/Med = 0.54x` (`USTECc`) và `100% SL Cap Hit` (`GBPUSDc`).")
    md.append("3. **Bước 3 (Khóa Mở Lệnh Khi Apply):** Lưu ý `6` luồng đang có vị thế `OPEN` (`B4, B7` trên Live; `B2, B11, B12, G1` trên Paper) sẽ bị `Open-Position Lock` chặn ghi SQLite trực tiếp cho tới khi lệnh đóng — hoàn toàn có thể kiểm chứng A/B trước trong `scratch/`.")

    out_md_path = OUT_DIR / "pre_backtest_survey.md"
    out_md_path.write_text("\n".join(md) + "\n", encoding="utf-8")
    print(f"WROTE {out_json_path} ({out_json_path.stat().st_size} bytes)")
    print(f"WROTE {out_md_path} ({out_md_path.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
