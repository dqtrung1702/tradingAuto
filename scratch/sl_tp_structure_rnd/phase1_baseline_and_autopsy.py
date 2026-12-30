from __future__ import annotations

import json
import math
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.configs.risk_profiles import (
    EFFECTIVE_BUFFER_CAP_ATR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    US_SESSION_HOURS_UTC,
    US_SESSION_MAX_SL_MULT,
    get_risk_profile,
    resolve_dynamic_sl_tp_bounds,
)
from app.experimental_flows import (
    TIMEFRAMES,
    resolve_effective_flow_configs,
)
from app.indicators import atr
from app.smc_strategy import (
    find_liquidity_pools,
    find_unbroken_order_blocks,
)
from app.vector_core import (
    DEFAULT_BASE_TIMEFRAMES,
    VECTOR_MMAP_ENV_VAR,
    MmapBundle,
    load_merged_symbol_tensors,
)

FLOWS_23 = [
    "X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11",
    "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12",
]
SYMBOLS = ["XAUUSDc", "BTCUSDc"]
SINCE_45D_VN = "2026-11-13 00:00"
SINCE_90D_VN = "2026-09-29 00:00"

EXP_ROOT = ROOT / "scratch" / "sl_tp_structure_rnd"
MMAP_45D = ROOT / "scratch" / "vector_mmap" / "xau_btc_45d"
MMAP_90D = ROOT / "scratch" / "vector_mmap" / "xau_btc_90d"


def vn_to_utc(since_vn: str) -> pd.Timestamp:
    ts = pd.Timestamp(since_vn).tz_localize("Asia/Ho_Chi_Minh")
    return ts.tz_convert("UTC")


def ensure_mmap(target_dir: Path, since_vn: str) -> Path:
    if (target_dir / "manifest.json").exists():
        return target_dir
    start_utc = vn_to_utc(since_vn)
    main_ohlcv_dir = ROOT / "data" / "ohlcv"
    tune_ohlcv_dir = ROOT / "data" / "tuning" / "ohlcv"
    tick_dir = ROOT / "data" / "parquet_ticks"
    tensors_by_sym: dict[str, dict[str, Any]] = {}
    streams_by_sym: dict[str, Any] = {}
    all_tfs = tuple(sorted(set(DEFAULT_BASE_TIMEFRAMES) | {"1h", "2h", "3h", "4h", "1d", "1w"}))
    for sym in SYMBOLS:
        rp = get_risk_profile(sym)
        t_map, _, stream = load_merged_symbol_tensors(
            sym,
            all_tfs,
            start_utc,
            main_ohlcv_dir=main_ohlcv_dir,
            tuning_ohlcv_dir=tune_ohlcv_dir,
            parquet_ticks_dir=tick_dir,
            spread_cost=float(rp.spread_cost),
            slippage_cost=float(rp.slippage_cost),
        )
        tensors_by_sym[sym.upper()] = t_map
        streams_by_sym[sym.upper()] = stream
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    MmapBundle.export(
        target_dir,
        tensors_by_sym,
        streams_by_sym,
        start_utc_msc=int(start_utc.timestamp() * 1000),
    )
    return target_dir


def run_backtest_cli(
    flows: list[str],
    since_vn: str,
    out_dir: Path,
    mmap_dir: Path | None,
) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    existing = sorted(out_dir.glob("run_*.json"))
    if existing:
        return existing[-1]
    env = os.environ.copy()
    if mmap_dir is not None:
        env[VECTOR_MMAP_ENV_VAR] = str(mmap_dir)
    else:
        env.pop(VECTOR_MMAP_ENV_VAR, None)
    cmd = [
        sys.executable,
        str(ROOT / "scripts" / "backtest_live_parity.py"),
        "--symbols",
        ",".join(SYMBOLS),
        "--flows",
        ",".join(flows),
        "--since-vn",
        since_vn,
        "--no-seed-carry",
        "--manifest-dir",
        str(out_dir),
    ]
    res = subprocess.run(cmd, cwd=str(ROOT), env=env, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"Backtest failed ({res.returncode}):\n{res.stdout[-1500:]}\n{res.stderr[-1500:]}")
    created = sorted(out_dir.glob("run_*.json"))
    if not created:
        raise RuntimeError("No manifest created")
    return created[-1]


def verify_mmap_parity(mmap_45d: Path) -> dict[str, Any]:
    dir_direct = EXP_ROOT / "verify_direct_45d"
    dir_mmap = EXP_ROOT / "verify_mmap_45d"
    m_direct = run_backtest_cli(["X1", "B1"], SINCE_45D_VN, dir_direct, None)
    m_mmap = run_backtest_cli(["X1", "B1"], SINCE_45D_VN, dir_mmap, mmap_45d)
    d1 = json.loads(m_direct.read_text(encoding="utf-8"))
    d2 = json.loads(m_mmap.read_text(encoding="utf-8"))
    t1 = d1.get("trades", [])
    t2 = d2.get("trades", [])
    exact = len(t1) == len(t2) and all(
        (
            a.get("flow_id") == b.get("flow_id")
            and a.get("entry_utc") == b.get("entry_utc")
            and round(float(a.get("r_mult", 0.0)), 6) == round(float(b.get("r_mult", 0.0)), 6)
            and round(float(a.get("sl", 0.0)), 6) == round(float(b.get("sl", 0.0)), 6)
            and round(float(a.get("tp", 0.0)), 6) == round(float(b.get("tp", 0.0)), 6)
        )
        for a, b in zip(t1, t2)
    )
    if not exact:
        raise RuntimeError(f"Mmap parity mismatch: direct={len(t1)} vs mmap={len(t2)}")
    return {"verified_flows": ["X1", "B1"], "trade_count": len(t1), "exact_1_to_1": exact}


def run_entry_autopsy(manifest_path: Path, tag: str) -> Path:
    out_json = EXP_ROOT / f"entry_autopsy_{tag}.json"
    if out_json.exists():
        return out_json
    cmd = [
        sys.executable,
        str(ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "scripts" / "entry_autopsy.py"),
        "--manifest",
        str(manifest_path),
        "--flows",
        ",".join(FLOWS_23),
        "--json-out",
        str(out_json),
    ]
    res = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True)
    if res.returncode != 0:
        cmd_no_json = [
            sys.executable,
            str(ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "scripts" / "entry_autopsy.py"),
            "--manifest",
            str(manifest_path),
            "--flows",
            ",".join(FLOWS_23),
        ]
        res2 = subprocess.run(cmd_no_json, cwd=str(ROOT), capture_output=True, text=True)
        (EXP_ROOT / f"entry_autopsy_{tag}.txt").write_text(res2.stdout + "\n" + res2.stderr, encoding="utf-8")
        return EXP_ROOT / f"entry_autopsy_{tag}.txt"
    return out_json


def analyze_sl_tp_geometry(manifest_path: Path, mmap_dir: Path, tag: str) -> dict[str, Any]:
    import scripts.backtest_live_parity as blp

    eff_cfgs = {c.flow_id: c for c in resolve_effective_flow_configs()}
    seeds_raw = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
    seeds: dict[str, dict[str, Any]] = {}
    for fid, raw_d in seeds_raw.items():
        merged = dict(raw_d)
        if fid in eff_cfgs:
            ec = eff_cfgs[fid]
            for attr in ("poi_kind", "trigger_tf", "setup_tf", "macro_tf", "swing_left", "eqh_tolerance_atr", "buffer_atr_mult", "buffer_cap_atr", "sl_min_dist", "sl_max_dist", "max_sl_atr", "tp_floor", "tp_ceiling"):
                if hasattr(ec, attr):
                    merged[attr] = getattr(ec, attr)
        seeds[fid] = merged
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    trades = [t for t in manifest.get("trades", []) if t.get("flow_id") in FLOWS_23]
    bundle = MmapBundle.attach(str(mmap_dir))

    needed_tfs = {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h", "1d"}
    frames_by_sym: dict[str, dict[str, pd.DataFrame]] = {}
    streams_by_sym: dict[str, Any] = {}
    close_ts_by_sym_tf: dict[tuple[str, str], pd.Series] = {}

    for sym in SYMBOLS:
        f_map = bundle.get_symbol_frames(sym, sorted(needed_tfs))
        st_tensor = bundle.get_stream_tensor(sym)
        stream = blp.SymbolPriceStream.from_tensor(st_tensor)
        blp._merge_ohlcv_from_ticks(
            f_map,
            stream,
            {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"},
        )
        for tf in list(f_map.keys()):
            blp._ensure_tf_frame(f_map, tf)
            df = f_map.get(tf)
            if df is not None and not df.empty and "datetime" in df.columns:
                td = TIMEFRAMES.get(tf, pd.Timedelta(minutes=15))
                close_ts_by_sym_tf[(sym, tf)] = pd.to_datetime(df["datetime"], utc=True) + td
        frames_by_sym[sym] = f_map
        streams_by_sym[sym] = stream

    stats_by_flow: dict[str, dict[str, Any]] = {}
    stats_by_kind: dict[str, dict[str, Any]] = {}

    def _init_bucket() -> dict[str, Any]:
        return {
            "n": 0,
            "net_r": 0.0,
            "wins": 0,
            "losses": 0,
            "sl_clamped_compressed": 0,
            "sl_clamped_compressed_net_r": 0.0,
            "sl_clamped_compressed_losses": 0,
            "sl_clamped_inflated": 0,
            "sl_clamped_inflated_net_r": 0.0,
            "tp_overshot_pool_or_wall": 0,
            "tp_overshot_giveback_losses": 0,
            "tp_overshot_giveback_r": 0.0,
            "tp_floating_no_pool_near": 0,
            "tp_undershot_runner_missed": 0,
            "blocked_by_wall_lt_1_2r": 0,
            "blocked_by_wall_net_r": 0.0,
        }

    for tr in trades:
        fid = str(tr["flow_id"])
        cfg = seeds.get(fid, {})
        pkind = str(cfg.get("poi_kind", "unknown"))
        sym = str(tr["symbol"])
        side = str(tr["side"]).lower()
        entry = float(tr["entry"])
        sl = float(tr["sl"])
        tp = float(tr["tp"])
        risk = abs(entry - sl)
        rew = abs(tp - entry)
        r_mult = float(tr.get("r_mult", 0.0))
        entry_utc = pd.Timestamp(tr["entry_utc"])
        if entry_utc.tzinfo is None:
            entry_utc = entry_utc.tz_localize("UTC")
        else:
            entry_utc = entry_utc.tz_convert("UTC")
        exit_utc = pd.Timestamp(tr["exit_utc"])
        if exit_utc.tzinfo is None:
            exit_utc = exit_utc.tz_localize("UTC")
        else:
            exit_utc = exit_utc.tz_convert("UTC")

        b_f = stats_by_flow.setdefault(fid, {"poi_kind": pkind, "symbol": sym, **_init_bucket()})
        b_k = stats_by_kind.setdefault(pkind, _init_bucket())

        for b in (b_f, b_k):
            b["n"] += 1
            b["net_r"] += r_mult
            if r_mult > 0:
                b["wins"] += 1
            elif r_mult < 0:
                b["losses"] += 1

        trig_tf = str(cfg.get("trigger_tf", "5min"))
        setup_tf = str(cfg.get("setup_tf", "15min"))
        macro_tf = str(cfg.get("macro_tf", "1h"))
        sw_left = int(cfg.get("swing_left", 2))
        eqh_tol = float(cfg.get("eqh_tolerance_atr", 0.12))

        f_map = frames_by_sym[sym]
        t_df = f_map[trig_tf]
        s_df = f_map[setup_tf]
        m_df = f_map[macro_tf]

        idx_t = int(close_ts_by_sym_tf[(sym, trig_tf)].searchsorted(entry_utc, side="right"))
        idx_s = int(close_ts_by_sym_tf[(sym, setup_tf)].searchsorted(entry_utc, side="right"))
        idx_m = int(close_ts_by_sym_tf[(sym, macro_tf)].searchsorted(entry_utc, side="right"))
        if idx_t < 15 or idx_s < 10:
            continue

        t_sub = t_df.iloc[max(0, idx_t - 140) : idx_t].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True) if idx_m >= 8 else None

        cur_atr = float(atr(t_sub, 14).iloc[-1])
        if not math.isfinite(cur_atr) or cur_atr <= 0 or risk <= 0:
            continue

        rp = get_risk_profile(sym)
        tf_mins = TIMEFRAMES.get(trig_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
        max_tf_scale_f = round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)
        tp_tf_scale_f = round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)
        is_sfp = pkind in ("sfp_sweep", "key_liquidity_sfp")
        eff_max_sl_atr = cfg.get("max_sl_atr") if cfg.get("max_sl_atr") is not None else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
        dyn_b = resolve_dynamic_sl_tp_bounds(
            sym,
            sl_min_override=cfg.get("sl_min_dist"),
            sl_max_override=cfg.get("sl_max_dist"),
            tp_floor_override=cfg.get("tp_floor"),
            tp_ceiling_override=cfg.get("tp_ceiling"),
            max_tf_scale=max_tf_scale_f,
            tp_tf_scale=tp_tf_scale_f,
            regime_atr_15m=None,
            current_price=entry,
        )
        if dyn_b["sl_min_override"] is not None:
            min_dist = max(float(dyn_b["sl_min_override"]), cur_atr * float(rp.atr_floor_mult))
        else:
            min_dist = max(float(dyn_b["abs_min_dist"]), min(float(dyn_b["min_dist"]), cur_atr * float(rp.atr_floor_mult)))
        max_dist = float(dyn_b["sl_max_dist"])
        bar_hr = int(pd.to_datetime(t_sub.iloc[-1]["datetime"], utc=True).hour)
        if US_SESSION_HOURS_UTC[0] <= bar_hr <= US_SESSION_HOURS_UTC[1]:
            max_dist *= float(US_SESSION_MAX_SL_MULT)
            min_dist = max(min_dist, min(max_dist * 0.35, cur_atr * 0.95))
        max_dist = max(min_dist, min(max_dist, cur_atr * float(eff_max_sl_atr)))

        tol_px = max(cur_atr * 0.03, 1e-6)
        retest_win = min(len(t_sub), max(6, sw_left * 3))
        recent = t_sub.tail(retest_win)
        buf_mult = float(cfg.get("buffer_atr_mult", 0.7))
        buf_cap = float(cfg.get("buffer_cap_atr") if cfg.get("buffer_cap_atr") is not None else EFFECTIVE_BUFFER_CAP_ATR)
        local_buf = min(cur_atr * buf_mult, cur_atr * buf_cap)
        raw_ext_dist = (entry - (float(recent["low"].min()) - local_buf)) if side == "buy" else ((float(recent["high"].max()) + local_buf) - entry)

        is_compressed = (abs(risk - max_dist) <= tol_px) and (raw_ext_dist > max_dist + tol_px)
        is_inflated = (abs(risk - min_dist) <= tol_px) and (raw_ext_dist < min_dist - tol_px)

        if is_compressed:
            for b in (b_f, b_k):
                b["sl_clamped_compressed"] += 1
                b["sl_clamped_compressed_net_r"] += r_mult
                if r_mult < 0:
                    b["sl_clamped_compressed_losses"] += 1
        elif is_inflated:
            for b in (b_f, b_k):
                b["sl_clamped_inflated"] += 1
                b["sl_clamped_inflated_net_r"] += r_mult

        pit_ext = blp._get_pit_external_pools(sym, entry_utc, s_sub)
        pools = find_liquidity_pools(
            t_sub,
            s_sub,
            m_sub,
            swing_left=sw_left,
            eqh_tolerance_atr=eqh_tol,
            external_pools=pit_ext,
        )
        opp_pool_side = "sell" if side == "buy" else "buy"
        ahead_pools = [
            float(p.price)
            for p in pools
            if p.side == opp_pool_side
            and ((float(p.price) > entry + 0.15 * cur_atr) if side == "buy" else (float(p.price) < entry - 0.15 * cur_atr))
        ]

        opp_ob_side = "sell" if side == "buy" else "buy"
        wall_levels: list[float] = []
        for tf_w in ("1h", "4h"):
            if (sym, tf_w) in close_ts_by_sym_tf:
                idx_w = int(close_ts_by_sym_tf[(sym, tf_w)].searchsorted(entry_utc, side="right"))
                if idx_w >= 25:
                    w_sub = f_map[tf_w].iloc[max(0, idx_w - 65) : idx_w].reset_index(drop=True)
                    for ob in find_unbroken_order_blocks(w_sub, opp_ob_side, left=2):
                        edge = float(ob.lower) if side == "buy" else float(ob.upper)
                        if (side == "buy" and edge > entry) or (side == "sell" and edge < entry):
                            wall_levels.append(edge)
        for ep in pit_ext or []:
            if ep.side == opp_pool_side and str(ep.kind).lower() in ("pdh", "pdl", "pwh", "pwl", "pmh", "pml", "d1_high", "d1_low"):
                ep_px = float(ep.price)
                if (side == "buy" and ep_px > entry) or (side == "sell" and ep_px < entry):
                    wall_levels.append(ep_px)

        if wall_levels:
            nearest_wall = min(wall_levels) if side == "buy" else max(wall_levels)
            wall_dist = abs(nearest_wall - entry)
            if wall_dist < 1.2 * risk:
                for b in (b_f, b_k):
                    b["blocked_by_wall_lt_1_2r"] += 1
                    b["blocked_by_wall_net_r"] += r_mult

        all_targets = sorted(set(ahead_pools + wall_levels), key=lambda px: abs(px - entry))
        stream = streams_by_sym[sym]
        e_msc = int(entry_utc.timestamp() * 1000)
        x_msc = int(exit_utc.timestamp() * 1000)
        mfe_px = entry
        if len(stream.tick_msc) > 0:
            i0 = int(stream.tick_msc.searchsorted(e_msc, side="left"))
            i1 = int(stream.tick_msc.searchsorted(x_msc, side="right"))
            if i1 > i0:
                if side == "buy":
                    mfe_px = float(stream.tick_bid[i0:i1].max())
                else:
                    mfe_px = float(stream.tick_ask[i0:i1].min())
        mfe_dist = max(0.0, (mfe_px - entry) if side == "buy" else (entry - mfe_px))

        between_targets = [
            px for px in all_targets
            if 0.8 * risk <= abs(px - entry) < rew - 0.15 * cur_atr
        ]
        if between_targets:
            for b in (b_f, b_k):
                b["tp_overshot_pool_or_wall"] += 1
            hit_intermediate = any(mfe_dist >= abs(px - entry) - 0.12 * cur_atr for px in between_targets)
            if hit_intermediate and r_mult <= 0.05:
                for b in (b_f, b_k):
                    b["tp_overshot_giveback_losses"] += 1
                    b["tp_overshot_giveback_r"] += r_mult

        near_tp_pool = any(abs(abs(px - entry) - rew) <= 0.25 * cur_atr for px in all_targets)
        if not near_tp_pool:
            for b in (b_f, b_k):
                b["tp_floating_no_pool_near"] += 1
            beyond_pools = [px for px in ahead_pools if rew + 0.25 * cur_atr < abs(px - entry) <= rew + 2.0 * cur_atr]
            if r_mult > 0.5 and beyond_pools and len(stream.tick_msc) > 0:
                post_end_msc = x_msc + 4 * 3600 * 1000
                p0 = int(stream.tick_msc.searchsorted(x_msc, side="left"))
                p1 = int(stream.tick_msc.searchsorted(post_end_msc, side="right"))
                if p1 > p0:
                    nxt = beyond_pools[0]
                    if side == "buy":
                        p_max = float(stream.tick_bid[p0:p1].max())
                        p_min = float(stream.tick_bid[p0:p1].min())
                        if p_max >= nxt - 0.1 * cur_atr and (tp - p_min) <= 0.35 * risk:
                            for b in (b_f, b_k):
                                b["tp_undershot_runner_missed"] += 1
                    else:
                        p_min = float(stream.tick_ask[p0:p1].min())
                        p_max = float(stream.tick_ask[p0:p1].max())
                        if p_min <= nxt + 0.1 * cur_atr and (p_max - tp) <= 0.35 * risk:
                            for b in (b_f, b_k):
                                b["tp_undershot_runner_missed"] += 1

    for d in (stats_by_flow, stats_by_kind):
        for k, v in d.items():
            for fk in list(v.keys()):
                if isinstance(v[fk], float):
                    v[fk] = round(v[fk], 3)

    total = _init_bucket()
    for v in stats_by_kind.values():
        for k in total:
            total[k] = round(total[k] + v[k], 3) if isinstance(total[k], float) else total[k] + v[k]

    out = {
        "tag": tag,
        "manifest": str(manifest_path),
        "total": total,
        "by_poi_kind": stats_by_kind,
        "by_flow": stats_by_flow,
    }
    (EXP_ROOT / f"geometry_autopsy_{tag}.json").write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
    return out


def main() -> None:
    EXP_ROOT.mkdir(parents=True, exist_ok=True)
    print("[1/5] Building MmapBundles (45d & 90d) for XAUUSDc, BTCUSDc...", flush=True)
    m45 = ensure_mmap(MMAP_45D, SINCE_45D_VN)
    m90 = ensure_mmap(MMAP_90D, SINCE_90D_VN)

    print("[2/5] Verifying 1:1 MmapBundle == Direct Load parity...", flush=True)
    parity_check = verify_mmap_parity(m45)
    print("  Parity check:", json.dumps(parity_check), flush=True)

    print("[3/5] Running V0 Baseline 45d & 90d across 23 XAU+BTC flows...", flush=True)
    man_45 = run_backtest_cli(FLOWS_23, SINCE_45D_VN, EXP_ROOT / "v0_baseline_45d", m45)
    man_90 = run_backtest_cli(FLOWS_23, SINCE_90D_VN, EXP_ROOT / "v0_baseline_90d", m90)
    print(f"  45d manifest: {man_45.name}", flush=True)
    print(f"  90d manifest: {man_90.name}", flush=True)

    print("[4/5] Running standard entry_autopsy.py on 45d & 90d...", flush=True)
    run_entry_autopsy(man_45, "45d")
    run_entry_autopsy(man_90, "90d")

    print("[5/5] Running SL/TP Structural & DOL Geometry Autopsy on 45d & 90d...", flush=True)
    g45 = analyze_sl_tp_geometry(man_45, m45, "45d")
    g90 = analyze_sl_tp_geometry(man_90, m90, "90d")

    print("\n=== SUMMARY 45D ===", flush=True)
    print(json.dumps(g45["total"], indent=2), flush=True)
    print("\n=== SUMMARY 90D ===", flush=True)
    print(json.dumps(g90["total"], indent=2), flush=True)


if __name__ == "__main__":
    main()
