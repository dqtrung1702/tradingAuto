from __future__ import annotations

import argparse
from collections import Counter
import contextlib
import ctypes
from dataclasses import fields, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import io
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import traceback
from typing import Any, Callable, Sequence
from zoneinfo import ZoneInfo

import pandas as pd

WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
if str(WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT))

from app.configs import FLOW_PAPER_INITIAL_BALANCE, get_risk_profile, get_symbol_profile
from app.paper_store import PaperStore
from app.vector_core import (
    DEFAULT_BASE_TIMEFRAMES,
    MmapBundle,
    VECTOR_MMAP_ENV_VAR,
    load_merged_symbol_tensors,
)
from tools.radartrading_ops import (
    compare_manifests_programmatic,
    evaluate_graduation_gates,
    get_flows_roster_ssot,
    resolve_root_dir,
)
from tools.radartrading_ops.diagnostics import (
    DEFAULT_MIN_SCALP_TICK_COVERAGE_PCT,
    DEFAULT_MIN_SCALP_TICK_TRADES,
    SCALP_TRIGGER_TIMEFRAMES,
    _compute_trade_excursion,
    _load_symbol_frames_and_streams,
    resolve_main_ohlcv_dir,
)
from tools.radartrading_ops.roster_ssot import get_flow_catalog_descriptors
from tools.radartrading_ops.safe_patch import (
    EXPERIMENTAL_API_KEYS,
    EXPERIMENTAL_CLEARABLE_KEYS,
    L1_CLEARABLE_KEYS,
    L2_CLEARABLE_KEYS,
    _seed_core_auto_state_from_profile,
    _validate_and_draft_core_auto_state,
    _validate_and_draft_experimental_config,
    _write_json_atomic,
)

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

CANONICAL_POI_FAMILIES: tuple[str, ...] = (
    "ob",
    "sfp",
    "breaker",
    "liq_breakout",
    "liq_flip",
    "ema",
    "div",
    "v_rev",
    "mean_rev",
)

POI_KIND_TO_FAMILY: dict[str, str] = {
    "smc_poi_stack": "ob",
    "ob_only": "ob",
    "ob_and_fvg": "ob",
    "composite_poi": "ob",
    "order_block": "ob",
    "displacement_ob": "ob",
    "fvg": "ob",
    "ifvg": "ob",
    "bpr_fvg": "ob",
    "displacement_fvg": "ob",
    "ict_2022": "ob",
    "silver_bullet": "ob",
    "ote_confluence": "ob",
    "sfp_sweep": "sfp",
    "key_liquidity_sfp": "sfp",
    "breaker_ob": "breaker",
    "unicorn": "breaker",
    "liq_breakout": "liq_breakout",
    "range_breakout": "liq_breakout",
    "liq_flip_retest": "liq_flip",
    "ema_pullback": "ema",
    "swing_sweep_div": "div",
    "v_reversal_breakout": "v_rev",
    "range_mean_reversion": "mean_rev",
}

POI_FAMILY_TUNABLE_PARAMS: dict[str, tuple[str, ...]] = {
    "ob": ("displacement_mult", "buffer_atr_mult", "max_chase_atr", "primary_rr", "swing_left"),
    "sfp": ("min_wick_body_ratio", "max_penetration_atr", "buffer_atr_mult", "min_pool_score", "primary_rr"),
    "breaker": ("displacement_mult", "buffer_atr_mult", "max_chase_atr", "retest_window_bars", "zone_ttl_bars"),
    "liq_breakout": ("displacement_mult", "min_body_ratio", "max_chase_atr", "min_pool_score", "buffer_atr_mult"),
    "liq_flip": ("displacement_mult", "retest_tol_atr", "max_penetration_atr", "min_pool_score", "retest_window_bars"),
    "ema": ("displacement_mult", "buffer_atr_mult", "max_mss_body_atr", "primary_rr", "swing_left"),
    "div": ("min_rsi_diff", "min_wick_body_ratio", "buffer_atr_mult", "max_penetration_atr", "primary_rr"),
    "v_rev": ("min_stretch_atr", "displacement_mult", "max_chase_atr", "max_macro_e21_overshoot_atr", "buffer_atr_mult"),
    "mean_rev": ("bb_std", "min_setup_e21_stretch_atr", "max_macro_adx", "buffer_atr_mult", "primary_rr"),
}

KNOWN_SL_PATHOLOGIES: tuple[str, ...] = (
    "STOP_HUNT_INDUCEMENT",
    "DEEP_EARLY_ENTRY",
    "GIVEBACK_OPPOSING_BARRIER",
    "WRONG_BIAS_OR_CHASE",
    "NO_LOCAL_PRICE_PATH",
)

HEAVY_TICK_SYMBOL_KEYWORDS: tuple[str, ...] = ("XAU", "BTC", "GOLD")
HEAVY_WORKER_RAM_GB = 1.8
LIGHT_WORKER_RAM_GB = 0.8
MMAP_HEAVY_WORKER_RAM_GB = 0.55
MMAP_LIGHT_WORKER_RAM_GB = 0.35
DEFAULT_MIN_HEADROOM_GB = 2.5
MIN_PARALLEL_WORKERS = 1
MAX_PARALLEL_WORKERS = 5
UNFAULTED_WORKER_GRACE_SEC = 8.0
MIN_PLATEAU_SPAN = 3


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _now_iso() -> str:
    return _now_utc().replace(microsecond=0).isoformat()


def map_poi_kind_to_family(poi_kind: str) -> str:
    norm = str(poi_kind or "").strip().lower()
    if norm in POI_KIND_TO_FAMILY:
        return POI_KIND_TO_FAMILY[norm]
    if "flip" in norm:
        return "liq_flip"
    if "breakout" in norm:
        return "liq_breakout"
    if "breaker" in norm:
        return "breaker"
    if "sfp" in norm:
        return "sfp"
    if "ema" in norm:
        return "ema"
    if "div" in norm:
        return "div"
    if "v_rev" in norm or "reversal" in norm:
        return "v_rev"
    return "ob"


class _WinMemoryStatusEx(ctypes.Structure):
    _fields_ = [
        ("dwLength", ctypes.c_ulong),
        ("dwMemoryLoad", ctypes.c_ulong),
        ("ullTotalPhys", ctypes.c_ulonglong),
        ("ullAvailPhys", ctypes.c_ulonglong),
        ("ullTotalPageFile", ctypes.c_ulonglong),
        ("ullAvailPageFile", ctypes.c_ulonglong),
        ("ullTotalVirtual", ctypes.c_ulonglong),
        ("ullAvailVirtual", ctypes.c_ulonglong),
        ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
    ]


def query_system_memory_gb() -> dict[str, Any]:
    gib = float(1024**3)
    if hasattr(ctypes, "windll") and hasattr(ctypes.windll, "kernel32"):
        try:
            stat = _WinMemoryStatusEx()
            stat.dwLength = ctypes.sizeof(_WinMemoryStatusEx)
            fn = ctypes.windll.kernel32.GlobalMemoryStatusEx
            ok = int(fn(ctypes.byref(stat)))
            if ok != 0 and stat.ullTotalPhys > 0:
                return {
                    "total_gb": round(float(stat.ullTotalPhys) / gib, 3),
                    "available_gb": round(float(stat.ullAvailPhys) / gib, 3),
                    "memory_load_pct": int(stat.dwMemoryLoad),
                    "source": "win32_GlobalMemoryStatusEx",
                }
        except Exception:
            pass

    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        try:
            raw = meminfo.read_text(encoding="utf-8", errors="replace")
            tot_kb: float | None = None
            avail_kb: float | None = None
            for line in raw.splitlines():
                if line.startswith("MemTotal:"):
                    tot_kb = float(line.split()[1])
                elif line.startswith("MemAvailable:"):
                    avail_kb = float(line.split()[1])
            if tot_kb and avail_kb is not None:
                used_pct = int(round((1.0 - avail_kb / max(tot_kb, 1.0)) * 100.0))
                return {
                    "total_gb": round(tot_kb / (1024.0 * 1024.0), 3),
                    "available_gb": round(avail_kb / (1024.0 * 1024.0), 3),
                    "memory_load_pct": used_pct,
                    "source": "linux_proc_meminfo",
                }
        except Exception:
            pass

    return {
        "total_gb": 8.0,
        "available_gb": 4.5,
        "memory_load_pct": 44,
        "source": "fallback_default",
    }


def get_available_physical_ram_gb() -> float:
    return float(query_system_memory_gb()["available_gb"])


def estimate_worker_ram_gb(symbols: Sequence[str] | str) -> float:
    if isinstance(symbols, str):
        parsed = [s.strip().upper() for s in symbols.split(",") if s.strip()]
    else:
        parsed = [str(s).strip().upper() for s in symbols if str(s).strip()]
    if not parsed:
        return HEAVY_WORKER_RAM_GB
    for sym in parsed:
        if any(kw in sym for kw in HEAVY_TICK_SYMBOL_KEYWORDS):
            return HEAVY_WORKER_RAM_GB
    return LIGHT_WORKER_RAM_GB


def compute_memory_aware_worker_limit(
    available_ram_gb: float,
    worker_ram_gb: float,
    *,
    headroom_gb: float = DEFAULT_MIN_HEADROOM_GB,
    max_workers_cap: int = MAX_PARALLEL_WORKERS,
) -> int:
    avail_f = float(available_ram_gb)
    worker_f = float(worker_ram_gb)
    hr_f = float(headroom_gb) if headroom_gb is not None else DEFAULT_MIN_HEADROOM_GB
    if not (math.isfinite(avail_f) and math.isfinite(worker_f) and math.isfinite(hr_f)):
        return MIN_PARALLEL_WORKERS
    eff_headroom = max(DEFAULT_MIN_HEADROOM_GB, hr_f)
    cap = max(MIN_PARALLEL_WORKERS, min(MAX_PARALLEL_WORKERS, int(max_workers_cap)))
    per_worker = max(0.1, worker_f)
    usable_gb = max(0.0, avail_f - eff_headroom)
    slots = int(math.floor((usable_gb / per_worker) + 1e-9))
    return max(MIN_PARALLEL_WORKERS, min(cap, slots))


def _collect_sl_pathology_by_flow(
    manifest_payload: dict[str, Any],
    roster: dict[str, Any],
    base_root: Path,
) -> dict[str, dict[str, Any]]:
    raw_trades = manifest_payload.get("trades") or []
    result: dict[str, dict[str, Any]] = {}
    for fid in roster["flows"]:
        result[fid] = {
            "sl_count": 0,
            "diagnosed_sl_count": 0,
            "pathology_counts": {},
            "pathology_shares": {},
            "dominant_sl_pathology": None,
            "dominant_sl_share": 0.0,
            "hunt_and_deep_count": 0,
            "hunt_and_deep_share": 0.0,
        }

    if not raw_trades:
        return result

    df = pd.DataFrame(raw_trades)
    df["flow_id_up"] = df["flow_id"].astype(str).str.strip().str.upper()
    df["outcome_up"] = df["outcome"].astype(str).str.strip().str.upper()
    sl_df = df[df["outcome_up"] == "SL"].copy().reset_index(drop=True)
    if sl_df.empty:
        return result

    sl_df["entry_utc"] = pd.to_datetime(sl_df["entry_utc"], format="ISO8601", utc=True)
    if "exit_utc" in sl_df.columns:
        sl_df["exit_utc"] = pd.to_datetime(sl_df["exit_utc"], format="ISO8601", utc=True)
    else:
        sl_df["exit_utc"] = sl_df["entry_utc"]

    need_stream_mask = pd.Series(True, index=sl_df.index)
    if "sl_pathology" in sl_df.columns:
        existing_vals = sl_df["sl_pathology"].fillna("").astype(str).str.strip()
        need_stream_mask = (existing_vals == "") | (existing_vals == "NO_LOCAL_PRICE_PATH")

    streams_by_sym: dict[str, Any] = {}
    if bool(need_stream_mask.any()):
        extra_tfs: set[str] = set()
        for fid in sl_df.loc[need_stream_mask, "flow_id_up"].unique().tolist():
            f_info = roster["flows"].get(str(fid))
            if f_info:
                for tf_v in f_info["timeframes"].values():
                    if tf_v:
                        extra_tfs.add(str(tf_v))
        min_entry = sl_df["entry_utc"].min()
        raw_start = manifest_payload.get("start_utc")
        if raw_start:
            ts_start = pd.Timestamp(raw_start)
            start_utc = ts_start.tz_localize("UTC") if ts_start.tzinfo is None else ts_start.tz_convert("UTC")
        else:
            start_utc = min_entry
        if min_entry < start_utc:
            start_utc = min_entry
        _, streams_by_sym = _load_symbol_frames_and_streams(
            sl_df.loc[need_stream_mask, "symbol"].astype(str).unique().tolist(),
            extra_tfs,
            start_utc,
            base_root,
        )

    counts_by_flow: dict[str, Counter[str]] = {fid: Counter() for fid in roster["flows"]}
    for rec in sl_df.to_dict(orient="records"):
        fid = str(rec["flow_id_up"])
        pre_bucket = str(rec.get("sl_pathology") or "").strip().upper()
        if pre_bucket and pre_bucket != "NO_LOCAL_PRICE_PATH":
            bucket = pre_bucket
        else:
            sym = str(rec.get("symbol") or "").strip()
            ex = _compute_trade_excursion(rec, streams_by_sym.get(sym))
            computed = str(ex.get("sl_pathology") or "").strip().upper()
            if computed and computed != "NO_LOCAL_PRICE_PATH":
                bucket = computed
            elif pre_bucket:
                bucket = pre_bucket
            else:
                bucket = computed or "NO_LOCAL_PRICE_PATH"
        counts_by_flow.setdefault(fid, Counter())[bucket] += 1

    for fid, cnt in counts_by_flow.items():
        sl_total = int(sum(cnt.values()))
        if sl_total == 0:
            continue
        diag_items = {k: int(v) for k, v in cnt.items() if k and k != "NO_LOCAL_PRICE_PATH"}
        diag_total = int(sum(diag_items.values()))
        denom = diag_total if diag_total > 0 else sl_total
        pool_for_dom = diag_items if diag_total > 0 else {k: int(v) for k, v in cnt.items() if k}

        shares: dict[str, float] = {
            k: round(float(v) / float(denom), 4)
            for k, v in sorted(pool_for_dom.items(), key=lambda kv: (-kv[1], kv[0]))
        }
        if pool_for_dom:
            dom_name, dom_cnt = sorted(pool_for_dom.items(), key=lambda kv: (-kv[1], kv[0]))[0]
            dom_share = round(float(dom_cnt) / float(denom), 4)
        else:
            dom_name, dom_share = None, 0.0

        hunt_deep_cnt = int(pool_for_dom.get("STOP_HUNT_INDUCEMENT", 0)) + int(pool_for_dom.get("DEEP_EARLY_ENTRY", 0))
        hunt_deep_share = round(float(hunt_deep_cnt) / float(denom), 4) if denom > 0 else 0.0

        result[fid] = {
            "sl_count": sl_total,
            "diagnosed_sl_count": diag_total,
            "pathology_counts": dict(sorted(cnt.items(), key=lambda kv: (-kv[1], kv[0]))),
            "pathology_shares": shares,
            "dominant_sl_pathology": dom_name,
            "dominant_sl_share": dom_share,
            "hunt_and_deep_count": hunt_deep_cnt,
            "hunt_and_deep_share": hunt_deep_share,
        }

    return result


def _score_flow_optimization_priority(
    grad_entry: dict[str, Any],
    sl_stats: dict[str, Any],
    sqlite_sl_drift: dict[str, Any] | None = None,
    *,
    min_pf: float,
    max_dd_limit_r: float,
) -> tuple[float, list[str]]:
    n = int(grad_entry["n"])
    db_drift = sqlite_sl_drift or {}
    db_n = int(db_drift.get("n") or 0)
    if n <= 0 and db_n <= 0:
        return 0.0, ["n=0 (no closed trades in window)"]

    score = 0.0
    reasons: list[str] = []

    if n > 0:
        net_r = float(grad_entry["net_r"])
        pf = float(grad_entry["pf"])
        mdd_r = float(grad_entry["max_dd_r"])
        rec = str(grad_entry["recommendation"])
        sl_drift = grad_entry.get("sl_drift") or {}

        if net_r < 0.0:
            add_s = 40.0 + min(30.0, abs(net_r) * 3.0)
            score += add_s
            reasons.append(f"net_r={net_r:+.2f}R < 0 (+{add_s:.1f})")
        if rec == "DEMOTE_TO_PAPER":
            score += 15.0
            reasons.append("LIVE flow failing gate (DEMOTE_TO_PAPER) (+15.0)")

        if pf < float(min_pf):
            gap = max(0.0, float(min_pf) - pf)
            add_pf = 18.0 + min(18.0, gap * 15.0)
            score += add_pf
            reasons.append(f"pf={pf:.2f} < {float(min_pf):.2f} (+{add_pf:.1f})")

        if mdd_r > float(max_dd_limit_r):
            add_dd = 18.0 + min(15.0, (mdd_r - float(max_dd_limit_r)) * 3.0)
            score += add_dd
            reasons.append(f"max_dd_r={mdd_r:.2f}R > {float(max_dd_limit_r):.2f}R (+{add_dd:.1f})")
        elif mdd_r >= 3.0:
            add_dd = min(14.0, (mdd_r - 3.0) * 3.5)
            if add_dd > 0.0:
                score += add_dd
                reasons.append(f"elevated max_dd_r={mdd_r:.2f}R (+{add_dd:.1f})")

        dom_path = sl_stats.get("dominant_sl_pathology")
        dom_share = float(sl_stats.get("dominant_sl_share") or 0.0)
        sl_cnt = int(sl_stats.get("sl_count") or 0)
        dom_triggered = False
        if dom_path and dom_path != "NO_LOCAL_PRICE_PATH" and sl_cnt >= 1 and dom_share >= 0.40:
            dom_triggered = True
            scale = 1.0 if sl_cnt >= 2 else 0.65
            add_sl = (15.0 + 15.0 * dom_share) * scale
            score += add_sl
            reasons.append(
                f"dominant_sl_pathology={dom_path} ({dom_share * 100.0:.1f}% >= 40%, sl_n={sl_cnt}) (+{add_sl:.1f})"
            )

        hunt_deep_share = float(sl_stats.get("hunt_and_deep_share") or 0.0)
        hunt_deep_cnt = int(sl_stats.get("hunt_and_deep_count") or 0)
        if hunt_deep_cnt >= 2 and hunt_deep_share >= 0.35:
            if not (dom_triggered and dom_path in ("STOP_HUNT_INDUCEMENT", "DEEP_EARLY_ENTRY")):
                add_hd = 12.0 + 12.0 * hunt_deep_share
                score += add_hd
                reasons.append(
                    f"anti_hunt_exposure=STOP_HUNT+DEEP_EARLY ({hunt_deep_share * 100.0:.1f}% >= 35%, hunted_n={hunt_deep_cnt}) (+{add_hd:.1f})"
                )

        if bool(sl_drift.get("alert")):
            score += 18.0
            reasons.append(
                f"manifest_creeping_sl_alert ({sl_drift.get('prior_sl_pct', 0.0):.0f}%->{sl_drift.get('tail_sl_pct', 0.0):.0f}%) (+18.0)"
            )
        elif sl_drift.get("drift_status") == "WATCH":
            score += 6.0
            reasons.append("manifest_sl_drift_watch (+6.0)")

    if bool(db_drift.get("alert")):
        score += 18.0
        reasons.append(
            f"sqlite_30d_creeping_sl_alert ({db_drift.get('prior_sl_pct', 0.0):.0f}%->{db_drift.get('tail_sl_pct', 0.0):.0f}%) (+18.0)"
        )
    elif db_drift.get("drift_status") == "WATCH":
        score += 6.0
        reasons.append("sqlite_30d_sl_drift_watch (+6.0)")

    if not reasons:
        reasons.append("healthy_baseline_low_urgency")

    return round(score, 2), reasons


def run_scout(
    manifest_path: Path | str,
    *,
    top_k: int = 6,
    tournament_id: str | None = None,
    out_path: Path | str | None = None,
    root_dir: Path | str | None = None,
    min_trades: int = 15,
    min_pf: float = 1.30,
    max_dd_r: float = 6.5,
    include_disabled: bool = False,
) -> dict[str, Any]:
    if int(top_k) <= 0:
        raise ValueError("top_k must be >= 1.")
    base_root = resolve_root_dir(root_dir)
    mp = Path(manifest_path)
    mp = mp.resolve() if mp.is_absolute() else (base_root / mp).resolve()
    if not mp.exists() or not mp.is_file():
        raise FileNotFoundError(f"Baseline manifest not found: {mp}")

    manifest_payload = json.loads(mp.read_text(encoding="utf-8"))
    roster = get_flows_roster_ssot(root_dir=base_root)
    grad = evaluate_graduation_gates(
        mp,
        root_dir=base_root,
        min_trades=min_trades,
        min_pf=min_pf,
        max_dd_r=max_dd_r,
    )
    sl_by_flow = _collect_sl_pathology_by_flow(manifest_payload, roster, base_root)

    candidates: list[dict[str, Any]] = []
    for fid, flow_ssot in roster["flows"].items():
        if not include_disabled and not bool(flow_ssot.get("enabled", True)):
            continue
        g_entry = grad["flows"][fid]
        sl_entry = sl_by_flow.get(fid) or {
            "sl_count": 0,
            "diagnosed_sl_count": 0,
            "pathology_counts": {},
            "pathology_shares": {},
            "dominant_sl_pathology": None,
            "dominant_sl_share": 0.0,
            "hunt_and_deep_count": 0,
            "hunt_and_deep_share": 0.0,
        }
        db_drift = flow_ssot.get("sl_drift_30d") or {}
        p_score, p_reasons = _score_flow_optimization_priority(
            g_entry,
            sl_entry,
            db_drift,
            min_pf=min_pf,
            max_dd_limit_r=max_dd_r,
        )
        poi_kind = str(flow_ssot["poi_kind"])
        poi_family = map_poi_kind_to_family(poi_kind)
        manifest_drift = g_entry.get("sl_drift") or {}

        candidates.append(
            {
                "flow_id": fid,
                "symbol": flow_ssot["symbol"],
                "engine": flow_ssot["engine"],
                "poi_kind": poi_kind,
                "poi_family": poi_family,
                "enabled": bool(flow_ssot["enabled"]),
                "current_mode": g_entry["current_mode"],
                "recommendation": g_entry["recommendation"],
                "timeframes": flow_ssot["timeframes"],
                "key_params": flow_ssot["key_params"],
                "metrics": {
                    "n": g_entry["n"],
                    "net_r": g_entry["net_r"],
                    "pf": g_entry["pf"],
                    "wr_pct": g_entry["wr_pct"],
                    "max_dd_r": g_entry["max_dd_r"],
                    "h1_net_r": g_entry["h1_net_r"],
                    "h2_net_r": g_entry["h2_net_r"],
                    "tick_n": g_entry["tick_n"],
                    "tick_net_r": g_entry["tick_net_r"],
                },
                "sl_pathology": sl_entry,
                "manifest_sl_drift": manifest_drift,
                "sqlite_sl_drift_30d": db_drift,
                "sl_drift_alert": bool(manifest_drift.get("alert")) or bool(db_drift.get("alert")),
                "priority_score": p_score,
                "priority_reasons": p_reasons,
            }
        )

    candidates.sort(
        key=lambda item: (
            1 if (int(item["metrics"]["n"]) > 0 or int((item["sqlite_sl_drift_30d"] or {}).get("n") or 0) > 0) else 0,
            float(item["priority_score"]),
            -float(item["metrics"]["net_r"]),
            float(item["metrics"]["max_dd_r"]),
            str(item["flow_id"]),
        ),
        reverse=True,
    )
    selected = candidates[: int(top_k)]

    poi_groups: dict[str, dict[str, Any]] = {}
    for fam in CANONICAL_POI_FAMILIES:
        fam_items = [it for it in selected if it["poi_family"] == fam]
        if not fam_items:
            continue
        fam_flows = [it["flow_id"] for it in fam_items]
        fam_symbols = sorted({it["symbol"] for it in fam_items})
        dom_paths = [
            f"{it['flow_id']}:{it['sl_pathology']['dominant_sl_pathology']}({it['sl_pathology']['dominant_sl_share']*100:.0f}%)"
            for it in fam_items
            if it["sl_pathology"].get("dominant_sl_pathology")
        ]
        tunables = list(POI_FAMILY_TUNABLE_PARAMS.get(fam, ("displacement_mult", "buffer_atr_mult", "primary_rr")))
        brief_txt = (
            f"Chuyên trách họ POI '{fam}' cho luồng {', '.join(fam_flows)} (mã {', '.join(fam_symbols)}). "
            f"Bệnh lý SL nổi bật: {', '.join(dom_paths) if dom_paths else 'cần X-Ray chi tiết'}. "
            f"Khảo sát lưới >= 3-5 điểm lân cận trên cùng start_utc={manifest_payload.get('start_utc')} "
            f"với các tham số ứng viên {tunables}, vượt đủ 5 cổng Referee (bao gồm Plateau Gate >= 3 điểm liên tiếp)."
        )
        poi_groups[fam] = {
            "poi_family": fam,
            "agent_role": f"Quant {fam.upper()} Specialist",
            "flows": fam_flows,
            "symbols": fam_symbols,
            "max_priority_score": max(float(it["priority_score"]) for it in fam_items),
            "tunable_parameters": tunables,
            "flow_diagnostics": fam_items,
            "subagent_brief": brief_txt,
        }

    eff_tour_id = (
        str(tournament_id).strip()
        if (tournament_id and str(tournament_id).strip())
        else f"tour_{_now_utc():%Y%m%dT%H%M%SZ}"
    )
    if out_path is not None:
        raw_out = Path(out_path)
        target_out = raw_out.resolve() if raw_out.is_absolute() else (base_root / raw_out).resolve()
    else:
        target_out = (base_root / "scratch" / "tournaments" / eff_tour_id / "scout_briefs.json").resolve()

    payload = {
        "schema_version": 1,
        "tournament_id": eff_tour_id,
        "generated_at_utc": _now_iso(),
        "manifest_path": str(mp),
        "start_utc": manifest_payload.get("start_utc"),
        "top_k_requested": int(top_k),
        "selected_count": len(selected),
        "selected_flows": selected,
        "poi_family_groups": poi_groups,
        "subagent_briefs": list(poi_groups.values()),
        "all_ranked_flows": candidates,
        "out_path": str(target_out),
    }
    _write_json_atomic(target_out, payload)
    return payload


def _resolve_locked_window_args(spec: dict[str, Any]) -> tuple[str | None, str | None, bool]:
    if bool(spec.get("full")):
        return "2026-08-15T00:00:00+00:00", None, True
    raw_start = spec.get("start_utc")
    if raw_start and str(raw_start).strip():
        ts = pd.Timestamp(str(raw_start).strip())
        ts_utc = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
        ts_floor = ts_utc.floor("min")
        since_vn = ts_floor.tz_convert(VN_TZ).strftime("%Y-%m-%d %H:%M")
        return ts_floor.isoformat(), since_vn, False
    raw_since_vn = spec.get("since_vn")
    if raw_since_vn and str(raw_since_vn).strip():
        dt_vn = datetime.strptime(str(raw_since_vn).strip(), "%Y-%m-%d %H:%M").replace(tzinfo=VN_TZ)
        ts_utc = pd.Timestamp(dt_vn).tz_convert("UTC")
        return ts_utc.isoformat(), str(raw_since_vn).strip(), False
    days = float(spec.get("days") if spec.get("days") is not None else 14.0)
    if not math.isfinite(days) or days <= 0.0:
        raise ValueError(f"Grid spec 'days' must be finite > 0 (got {spec.get('days')!r}).")
    ts_utc = (pd.Timestamp(_now_utc()) - pd.Timedelta(days=days)).floor("min")
    since_vn = ts_utc.tz_convert(VN_TZ).strftime("%Y-%m-%d %H:%M")
    return ts_utc.isoformat(), since_vn, False


def _normalize_grid_points(
    spec: dict[str, Any],
    catalog: dict[str, dict[str, Any]],
) -> tuple[list[str], list[str], list[dict[str, Any]]]:
    raw_flows = spec.get("flows")
    if isinstance(raw_flows, str):
        default_flows = [f.strip().upper() for f in raw_flows.split(",") if f.strip()]
    elif isinstance(raw_flows, list):
        default_flows = [str(f).strip().upper() for f in raw_flows if str(f).strip()]
    elif spec.get("flow_id"):
        default_flows = [str(spec["flow_id"]).strip().upper()]
    else:
        default_flows = []

    raw_syms = spec.get("symbols")
    if isinstance(raw_syms, str):
        default_symbols = [s.strip() for s in raw_syms.split(",") if s.strip()]
    elif isinstance(raw_syms, list):
        default_symbols = [str(s).strip() for s in raw_syms if str(s).strip()]
    else:
        default_symbols = []

    if not default_symbols and default_flows:
        seen_s: list[str] = []
        for fid in default_flows:
            if fid in catalog and catalog[fid]["symbol"] not in seen_s:
                seen_s.append(str(catalog[fid]["symbol"]))
        default_symbols = seen_s

    default_param = str(spec.get("param_name") or "").strip() or None
    raw_points = spec.get("points")
    if not isinstance(raw_points, list) or not raw_points:
        raise ValueError("Grid spec must contain a non-empty 'points' list.")

    normalized_points: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_points):
        if isinstance(item, (int, float)) and not isinstance(item, bool):
            if not default_param:
                raise ValueError("Numeric shorthand in 'points' requires top-level 'param_name'.")
            if not default_flows:
                raise ValueError("Numeric shorthand in 'points' requires top-level 'flow_id' or 'flows'.")
            p_val = float(item)
            if not math.isfinite(p_val):
                raise ValueError(f"Grid point at index {idx} has non-finite numeric value: {item!r}.")
            p_id = f"pt_{idx + 1:02d}_{default_param}_{p_val:g}"
            ov_map = {fid: {default_param: item} for fid in default_flows}
            normalized_points.append(
                {
                    "point_id": p_id,
                    "param_name": default_param,
                    "param_value": p_val,
                    "flows": list(default_flows),
                    "symbols": list(default_symbols),
                    "overrides": ov_map,
                    "command": None,
                }
            )
            continue

        if not isinstance(item, dict):
            raise ValueError(f"Invalid grid point at index {idx}: expected dict or number.")

        p_name = str(item.get("param_name") or default_param or "param").strip()
        if "param_value" not in item or item["param_value"] is None or isinstance(item["param_value"], bool):
            raise ValueError(f"Grid point at index {idx} missing numeric 'param_value'.")
        p_val = float(item["param_value"])
        if not math.isfinite(p_val):
            raise ValueError(f"Grid point at index {idx} has non-finite 'param_value': {item['param_value']!r}.")

        pt_flows_raw = item.get("flows")
        if isinstance(pt_flows_raw, str):
            pt_flows = [f.strip().upper() for f in pt_flows_raw.split(",") if f.strip()]
        elif isinstance(pt_flows_raw, list):
            pt_flows = [str(f).strip().upper() for f in pt_flows_raw if str(f).strip()]
        elif item.get("flow_id"):
            pt_flows = [str(item["flow_id"]).strip().upper()]
        else:
            pt_flows = list(default_flows)

        raw_ov = item.get("overrides")
        ov_map: dict[str, dict[str, Any]] = {}
        if isinstance(raw_ov, dict) and raw_ov:
            all_nested = all(isinstance(v, dict) for v in raw_ov.values())
            if all_nested and all(str(k).strip().upper() in catalog for k in raw_ov.keys()):
                for fk, fv in raw_ov.items():
                    ov_map[str(fk).strip().upper()] = dict(fv)
            else:
                if not pt_flows:
                    raise ValueError(f"Grid point {idx} has flat overrides without 'flow_id'/'flows'.")
                for fid in pt_flows:
                    ov_map[fid] = dict(raw_ov)
        elif item.get("command") is None:
            if not pt_flows:
                raise ValueError(f"Grid point {idx} requires 'flows'/'flow_id' when 'command' is not specified.")
            for fid in pt_flows:
                ov_map[fid] = {p_name: item["param_value"]}

        if not pt_flows and ov_map:
            pt_flows = sorted(ov_map.keys())

        pt_syms_raw = item.get("symbols")
        if isinstance(pt_syms_raw, str):
            pt_syms = [s.strip() for s in pt_syms_raw.split(",") if s.strip()]
        elif isinstance(pt_syms_raw, list):
            pt_syms = [str(s).strip() for s in pt_syms_raw if str(s).strip()]
        else:
            pt_syms = list(default_symbols)
        if not pt_syms and pt_flows:
            for fid in pt_flows:
                if fid in catalog and catalog[fid]["symbol"] not in pt_syms:
                    pt_syms.append(str(catalog[fid]["symbol"]))

        raw_pid = str(item.get("point_id") or "").strip()
        safe_pid = re.sub(r"[^A-Za-z0-9_.-]+", "_", raw_pid) if raw_pid else f"pt_{idx + 1:02d}_{p_name}_{p_val:g}"
        if any(existing["point_id"] == safe_pid for existing in normalized_points):
            raise ValueError(f"Duplicate point_id '{safe_pid}' in grid specification.")

        cmd_val = item.get("command")
        if cmd_val is not None and not (isinstance(cmd_val, list) and all(isinstance(x, str) for x in cmd_val)):
            raise ValueError(f"Grid point {idx} 'command' must be a list of strings.")

        normalized_points.append(
            {
                "point_id": safe_pid,
                "param_name": p_name,
                "param_value": p_val,
                "flows": pt_flows,
                "symbols": pt_syms,
                "overrides": ov_map,
                "command": cmd_val,
            }
        )

    all_flows = sorted({f for pt in normalized_points for f in pt["flows"]})
    all_syms = sorted({s for pt in normalized_points for s in pt["symbols"]})
    return all_flows, all_syms, normalized_points


def _apply_core_overrides_to_profile(prof: Any, slot: int, updates: dict[str, Any]) -> Any:
    prof_fields = {f.name for f in fields(prof)}
    patch_map: dict[str, Any] = {}
    if slot == 1:
        mapping = {
            "trigger_tf": "trigger_tf",
            "setup_tf": "setup_tf",
            "macro_tf": "macro_tf",
            "displacement_mult": "default_displacement_mult",
            "buffer_atr_mult": "default_buffer_atr_mult",
            "swing_left": "default_swing_left",
            "primary_rr": "default_primary_rr",
            "max_chase_atr": "l1_default_max_chase_atr",
            "max_mss_body_atr": "l1_default_max_mss_body_atr",
            "ob_only": "l1_ob_only",
            "l1_ob_only": "l1_ob_only",
            "align_setup_bias": "l1_align_setup",
            "l1_align_setup": "l1_align_setup",
            "london_ny_only": "l1_london_ny_only",
            "l1_london_ny_only": "l1_london_ny_only",
            "sl_min_dist": "l1_sl_min_dist",
            "sl_max_dist": "l1_sl_max_dist",
            "tp_floor": "l1_tp_floor",
            "tp_ceiling": "l1_tp_ceiling",
            "max_sl_atr": "l1_max_sl_atr",
            "max_sl_chase_atr": "l1_max_sl_chase_atr",
        }
    else:
        mapping = {
            "trigger_tf": "l2_trigger_tf",
            "l2_trigger_tf": "l2_trigger_tf",
            "setup_tf": "l2_setup_tf",
            "l2_setup_tf": "l2_setup_tf",
            "macro_tf": "l2_macro_tf",
            "l2_macro_tf": "l2_macro_tf",
            "buffer_atr_mult": "l2_default_buffer_atr_mult",
            "l2_buffer_atr_mult": "l2_default_buffer_atr_mult",
            "swing_left": "l2_default_swing_left",
            "l2_swing_left": "l2_default_swing_left",
            "min_penetration_atr": "l2_default_min_penetration_atr",
            "l2_min_penetration_atr": "l2_default_min_penetration_atr",
            "max_penetration_atr": "default_max_penetration_atr",
            "min_wick_body_ratio": "default_min_wick_body_ratio",
            "eqh_tolerance_atr": "default_eqh_tolerance_atr",
            "primary_rr": "l2_default_primary_rr",
            "l2_primary_rr": "l2_default_primary_rr",
            "min_pool_score": "l2_default_min_pool_score",
            "l2_min_pool_score": "l2_default_min_pool_score",
            "allow_counter_setup": "allow_l2_counter_setup",
            "l2_allow_counter_setup": "allow_l2_counter_setup",
            "exclude_htf_swing": "l2_exclude_htf_swing",
            "l2_exclude_htf_swing": "l2_exclude_htf_swing",
            "london_ny_only": "l2_london_ny_only",
            "sl_min_dist": "l2_sl_min_dist",
            "sl_max_dist": "l2_sl_max_dist",
            "tp_floor": "l2_tp_floor",
            "tp_ceiling": "l2_tp_ceiling",
            "max_sl_atr": "l2_max_sl_atr",
            "max_sl_chase_atr": "l2_max_sl_chase_atr",
        }
    for k, v in updates.items():
        if k == "align_setup_bias" and slot == 2 and "allow_l2_counter_setup" in prof_fields:
            patch_map["allow_l2_counter_setup"] = not bool(v)
            continue
        tgt = mapping.get(k)
        if tgt and tgt in prof_fields:
            patch_map[tgt] = v
    return replace(prof, **patch_map) if patch_map else prof


class _InMemoryBacktestCache:
    def __init__(self, btlp_mod: Any) -> None:
        self._btlp = btlp_mod
        self._ohlcv_cache: dict[tuple[str, str, str], pd.DataFrame] = {}
        self._stream_cache: dict[tuple[str, int, str], Any] = {}
        self._merged_frames_cache: dict[tuple[int, tuple[str, ...]], dict[str, pd.DataFrame]] = {}
        self._news_cache: dict[tuple[str, str], list[Any]] = {}
        self.stats: dict[str, int] = {
            "ohlcv_loads": 0,
            "ohlcv_hits": 0,
            "stream_loads": 0,
            "stream_hits": 0,
            "merge_runs": 0,
            "merge_hits": 0,
            "news_loads": 0,
            "news_hits": 0,
        }
        self._orig_load_frame: Any = None
        self._orig_stream_cls: Any = None
        self._orig_merge_ticks: Any = None
        self._orig_merge_news: Any = None

    def __enter__(self) -> _InMemoryBacktestCache:
        from app.ohlcv_store import ParquetOHLCVStore

        self._orig_load_frame = ParquetOHLCVStore.load_frame
        self._orig_stream_cls = self._btlp.SymbolPriceStream
        self._orig_merge_ticks = self._btlp._merge_ohlcv_from_ticks
        self._orig_merge_news = self._btlp._merge_archived_news_windows

        cache_self = self

        def _cached_load_frame(store_self: ParquetOHLCVStore, tf: str, sym: str) -> pd.DataFrame:
            key = (str(Path(store_self.base_dir).resolve()), str(tf), str(sym).strip().upper())
            if key in cache_self._ohlcv_cache:
                cache_self.stats["ohlcv_hits"] += 1
                return cache_self._ohlcv_cache[key]
            cache_self.stats["ohlcv_loads"] += 1
            df = cache_self._orig_load_frame(store_self, tf, sym)
            cache_self._ohlcv_cache[key] = df
            return df

        def _cached_stream_factory(symbol: str, frames: dict[str, pd.DataFrame], start_utc: pd.Timestamp, parquet_dir: Path) -> Any:
            key = (
                str(symbol).strip().upper(),
                int(pd.Timestamp(start_utc).value),
                str(Path(parquet_dir).resolve()),
            )
            if key in cache_self._stream_cache:
                cache_self.stats["stream_hits"] += 1
                return cache_self._stream_cache[key]
            cache_self.stats["stream_loads"] += 1
            stream_obj = cache_self._orig_stream_cls(symbol, frames, start_utc, parquet_dir)
            cache_self._stream_cache[key] = stream_obj
            return stream_obj

        def _cached_merge_ticks(frames: dict[str, pd.DataFrame], stream: Any, tfs: set[str]) -> None:
            key = (id(stream), tuple(sorted(str(t) for t in tfs)))
            if key in cache_self._merged_frames_cache:
                cache_self.stats["merge_hits"] += 1
                frames.update(cache_self._merged_frames_cache[key])
                return
            cache_self.stats["merge_runs"] += 1
            cache_self._orig_merge_ticks(frames, stream, tfs)
            cache_self._merged_frames_cache[key] = dict(frames)

        def _cached_merge_news(symbol: str, base_wins: list[Any]) -> list[Any]:
            key = (str(symbol).strip().upper(), str(cache_self._btlp.ROOT))
            if key in cache_self._news_cache:
                cache_self.stats["news_hits"] += 1
                return list(cache_self._news_cache[key])
            cache_self.stats["news_loads"] += 1
            merged = list(cache_self._orig_merge_news(symbol, base_wins))
            cache_self._news_cache[key] = merged
            return list(merged)

        setattr(ParquetOHLCVStore, "load_frame", _cached_load_frame)
        setattr(self._btlp, "SymbolPriceStream", _cached_stream_factory)
        setattr(self._btlp, "_merge_ohlcv_from_ticks", _cached_merge_ticks)
        setattr(self._btlp, "_merge_archived_news_windows", _cached_merge_news)
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        from app.ohlcv_store import ParquetOHLCVStore

        if self._orig_load_frame is not None:
            setattr(ParquetOHLCVStore, "load_frame", self._orig_load_frame)
        if self._orig_stream_cls is not None:
            setattr(self._btlp, "SymbolPriceStream", self._orig_stream_cls)
        if self._orig_merge_ticks is not None:
            setattr(self._btlp, "_merge_ohlcv_from_ticks", self._orig_merge_ticks)
        if self._orig_merge_news is not None:
            setattr(self._btlp, "_merge_archived_news_windows", self._orig_merge_news)


def _execute_isolated_worker_job_dict(job: dict[str, Any]) -> int:
    base_root = Path(job["root_dir"]).resolve()
    out_dir = Path(job["out_dir"]).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    overrides: dict[str, dict[str, Any]] = job.get("overrides") or {}
    flows: list[str] = job.get("flows") or []
    symbols: list[str] = job.get("symbols") or []

    old_env_root = os.environ.get("RADARTRADING_ROOT")
    old_env_ws = os.environ.get("RADAR_WORKSPACE_DIR")
    os.environ["RADARTRADING_ROOT"] = str(base_root)
    os.environ["RADAR_WORKSPACE_DIR"] = str(base_root)

    if str(WORKSPACE_ROOT / "scripts") not in sys.path:
        sys.path.insert(0, str(WORKSPACE_ROOT / "scripts"))
    import scripts.backtest_live_parity as btlp
    from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowConfig, resolve_effective_flow_configs

    orig_root = btlp.ROOT
    orig_manifest_dir = btlp.DEFAULT_MANIFEST_DIR
    orig_load_exp = btlp._load_experimental_configs
    orig_get_prof = btlp.get_symbol_profile
    orig_has_auto = PaperStore.has_symbol_auto_state
    orig_get_auto = PaperStore.get_auto_state
    old_argv = list(sys.argv)

    try:
        btlp.ROOT = base_root
        btlp.DEFAULT_MANIFEST_DIR = base_root / "data" / "backtest_runs"

        catalog = get_flow_catalog_descriptors(base_root)
        exp_ov_by_fid: dict[str, dict[str, Any]] = {}
        core_ov_by_sym: dict[str, list[tuple[str, int, dict[str, Any]]]] = {}
        exp_base_map = {c.flow_id.upper(): c for c in DEFAULT_EXPERIMENTAL_FLOWS}
        exp_valid_fields = {f.name for f in fields(ExperimentalFlowConfig)} - {"flow_id"}
        core_to_exp_key = {
            "l1_live_mode": "live_mode",
            "l2_live_mode": "live_mode",
            "l2_enabled": "enabled",
            "l2_trigger_tf": "trigger_tf",
            "l2_setup_tf": "setup_tf",
            "l2_macro_tf": "macro_tf",
            "l2_buffer_atr_mult": "buffer_atr_mult",
            "l2_swing_left": "swing_left",
            "l2_min_penetration_atr": "min_penetration_atr",
            "l2_primary_rr": "primary_rr",
            "l2_min_opposing_rr": "min_opposing_rr",
            "l2_max_opposing_rr": "max_opposing_rr",
            "l2_min_pool_score": "min_pool_score",
            "l2_allow_counter_setup": "allow_counter_setup",
            "l2_exclude_htf_swing": "exclude_htf_swing",
            "l1_sl_min_dist": "sl_min_dist",
            "l2_sl_min_dist": "sl_min_dist",
            "l1_sl_max_dist": "sl_max_dist",
            "l2_sl_max_dist": "sl_max_dist",
            "l1_tp_floor": "tp_floor",
            "l2_tp_floor": "tp_floor",
            "l1_tp_ceiling": "tp_ceiling",
            "l2_tp_ceiling": "tp_ceiling",
            "l1_max_sl_atr": "max_sl_atr",
            "l2_max_sl_atr": "max_sl_atr",
            "l1_max_sl_chase_atr": "max_sl_chase_atr",
            "l2_max_sl_chase_atr": "max_sl_chase_atr",
            "l1_ob_only": "ob_only",
            "l1_align_setup": "align_setup_bias",
            "l1_london_ny_only": "london_ny_only",
        }

        for raw_fid, upd in overrides.items():
            fid = str(raw_fid).strip().upper()
            if fid not in catalog:
                raise ValueError(f"Unknown flow_id in grid override: {fid!r}")
            desc = catalog[fid]
            if desc["engine"] == "experimental":
                exp_ov_by_fid[fid] = dict(upd)
            else:
                slot_num = int(desc["slot"])
                sym_up = str(desc["symbol"]).upper()
                if fid in exp_base_map:
                    core_slot_allowed = (
                        {
                            "enabled", "live_mode", "execution_mode", "requested_mode", "l1_live_mode",
                            "trigger_tf", "setup_tf", "macro_tf", "timeframe_preset",
                            "displacement_mult", "buffer_atr_mult", "swing_left",
                            "max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr",
                            "primary_rr", "max_chase_atr", "max_mss_body_atr",
                            "sl_min_dist", "l1_sl_min_dist", "sl_max_dist", "l1_sl_max_dist",
                            "tp_floor", "l1_tp_floor", "tp_ceiling", "l1_tp_ceiling",
                            "max_sl_atr", "l1_max_sl_atr", "max_sl_chase_atr", "l1_max_sl_chase_atr",
                            "ob_only", "l1_ob_only", "align_setup_bias", "l1_align_setup",
                            "london_ny_only", "l1_london_ny_only",
                            *(f"clear_{k}" for k in L1_CLEARABLE_KEYS),
                            "clear_sl_min_dist", "clear_sl_max_dist", "clear_tp_floor", "clear_tp_ceiling",
                            "clear_max_sl_atr", "clear_max_sl_chase_atr", "clear_ob_only",
                            "clear_align_setup_bias", "clear_london_ny_only",
                        }
                        if slot_num == 1
                        else {
                            "enabled", "l2_enabled", "live_mode", "execution_mode", "requested_mode", "l2_live_mode",
                            "trigger_tf", "l2_trigger_tf", "setup_tf", "l2_setup_tf", "macro_tf", "l2_macro_tf",
                            "timeframe_preset", "l2_timeframe_preset", "displacement_mult",
                            "buffer_atr_mult", "l2_buffer_atr_mult", "swing_left", "l2_swing_left",
                            "min_penetration_atr", "l2_min_penetration_atr",
                            "max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr",
                            "primary_rr", "l2_primary_rr", "min_opposing_rr", "l2_min_opposing_rr",
                            "max_opposing_rr", "l2_max_opposing_rr", "min_pool_score", "l2_min_pool_score",
                            "allow_counter_setup", "l2_allow_counter_setup", "align_setup_bias",
                            "exclude_htf_swing", "l2_exclude_htf_swing",
                            "sl_min_dist", "l2_sl_min_dist", "sl_max_dist", "l2_sl_max_dist",
                            "tp_floor", "l2_tp_floor", "tp_ceiling", "l2_tp_ceiling",
                            "max_sl_atr", "l2_max_sl_atr", "max_sl_chase_atr", "l2_max_sl_chase_atr",
                            *(f"clear_{k}" for k in L2_CLEARABLE_KEYS),
                            "clear_min_pool_score", "clear_allow_counter_setup", "clear_exclude_htf_swing",
                            "clear_sl_min_dist", "clear_sl_max_dist", "clear_tp_floor", "clear_tp_ceiling",
                            "clear_max_sl_atr", "clear_max_sl_chase_atr",
                        }
                    )
                    for uk in upd:
                        if uk not in core_slot_allowed and uk not in EXPERIMENTAL_API_KEYS:
                            raise ValueError(f"{fid}: unsupported update field {uk!r} for core flow slot {slot_num}.")
                    mapped_exp_upd: dict[str, Any] = {}
                    def_base = exp_base_map[fid]
                    for uk, uv in upd.items():
                        if uk in ("timeframe_preset", "l2_timeframe_preset"):
                            continue
                        if uk.startswith("clear_"):
                            raw_t = uk[6:]
                            mapped_t = core_to_exp_key.get(raw_t, raw_t)
                            if mapped_t in EXPERIMENTAL_CLEARABLE_KEYS and bool(uv):
                                mapped_exp_upd[f"clear_{mapped_t}"] = True
                            elif mapped_t in ("ob_only", "align_setup_bias", "london_ny_only", "allow_counter_setup", "exclude_htf_swing") and bool(uv):
                                mapped_exp_upd[mapped_t] = getattr(def_base, mapped_t)
                            continue
                        mapped_k = core_to_exp_key.get(uk, uk)
                        if mapped_k in exp_valid_fields or mapped_k in ("execution_mode", "requested_mode"):
                            if uv is None and mapped_k not in EXPERIMENTAL_CLEARABLE_KEYS:
                                mapped_exp_upd[mapped_k] = getattr(def_base, mapped_k)
                            else:
                                mapped_exp_upd[mapped_k] = uv
                    if mapped_exp_upd:
                        exp_ov_by_fid[fid] = mapped_exp_upd
                    core_upd_subset = {uk: uv for uk, uv in upd.items() if uk in core_slot_allowed}
                    if core_upd_subset:
                        core_ov_by_sym.setdefault(sym_up, []).append((fid, slot_num, core_upd_subset))
                else:
                    core_ov_by_sym.setdefault(sym_up, []).append((fid, slot_num, dict(upd)))

        def _patched_load_exp_configs() -> list[Any]:
            cfgs = resolve_effective_flow_configs(root_dir=base_root)
            patched = []
            for cfg in cfgs:
                fid = cfg.flow_id.upper()
                if fid in exp_ov_by_fid:
                    patched.append(_validate_and_draft_experimental_config(cfg, exp_ov_by_fid[fid]))
                else:
                    patched.append(cfg)
            return patched

        setattr(btlp, "_load_experimental_configs", _patched_load_exp_configs)

        if core_ov_by_sym:
            main_db = (base_root / "data" / "paper_trading.sqlite3").resolve()
            draft_states: dict[str, Any] = {}
            patched_profiles: dict[str, Any] = {}

            ro_store = PaperStore(main_db) if main_db.exists() else None

            for sym_up, items in core_ov_by_sym.items():
                base_prof = get_symbol_profile(sym_up)
                if base_prof is None:
                    continue
                cur_prof = base_prof
                if ro_store is not None:
                    cur_state = _seed_core_auto_state_from_profile(base_prof.symbol, ro_store)
                else:
                    from tools.radartrading_ops.safe_patch import PaperAutoState

                    cur_state = PaperAutoState(
                        enabled=bool(base_prof.enable_luong_1),
                        setup_json=None,
                        baseline_date="2026-01-01",
                        baseline_equity=Decimal(str(FLOW_PAPER_INITIAL_BALANCE)),
                        strategy_mode="smc",
                        timeframe_preset=base_prof.timeframe_preset,
                        trigger_tf=base_prof.trigger_tf,
                        setup_tf=base_prof.setup_tf,
                        macro_tf=base_prof.macro_tf,
                        displacement_mult=float(base_prof.default_displacement_mult),
                        bypass_daily_loss=False,
                        buffer_atr_mult=float(base_prof.default_buffer_atr_mult),
                        swing_left=int(base_prof.default_swing_left),
                        max_penetration_atr=float(base_prof.default_max_penetration_atr),
                        min_wick_body_ratio=float(base_prof.default_min_wick_body_ratio),
                        eqh_tolerance_atr=float(base_prof.default_eqh_tolerance_atr),
                        l2_enabled=bool(base_prof.enable_luong_2),
                        l2_timeframe_preset=str(base_prof.l2_timeframe_preset or base_prof.timeframe_preset),
                        l2_trigger_tf=str(base_prof.l2_trigger_tf or base_prof.trigger_tf),
                        l2_setup_tf=str(base_prof.l2_setup_tf or base_prof.setup_tf),
                        l2_macro_tf=str(base_prof.l2_macro_tf or base_prof.macro_tf),
                        l2_buffer_atr_mult=float(base_prof.l2_default_buffer_atr_mult),
                        l2_swing_left=int(base_prof.l2_default_swing_left),
                        l2_live_mode=bool(base_prof.l2_live_mode),
                        l1_live_mode=bool(base_prof.l1_live_mode),
                    )
                for fid, slot_num, upd in items:
                    cur_state = _validate_and_draft_core_auto_state(
                        fid,
                        slot_num,
                        base_prof.symbol,
                        cur_state,
                        upd,
                        Decimal(str(FLOW_PAPER_INITIAL_BALANCE)),
                    )
                    cur_prof = _apply_core_overrides_to_profile(cur_prof, slot_num, upd)
                draft_states[sym_up] = cur_state
                patched_profiles[sym_up] = cur_prof

            def _patched_get_prof(sym: str) -> Any:
                up = str(sym or "").strip().upper()
                if up in patched_profiles:
                    return patched_profiles[up]
                return orig_get_prof(sym)

            setattr(btlp, "get_symbol_profile", _patched_get_prof)

            def _patched_has_auto(self: PaperStore, symbol: str) -> bool:
                if Path(self.db_path).resolve() == main_db and str(symbol).strip().upper() in draft_states:
                    return True
                return orig_has_auto(self, symbol)

            def _patched_get_auto(self: PaperStore, symbol: str | None = None) -> Any:
                if symbol and Path(self.db_path).resolve() == main_db:
                    up = str(symbol).strip().upper()
                    if up in draft_states:
                        return draft_states[up]
                return orig_get_auto(self, symbol)

            setattr(PaperStore, "has_symbol_auto_state", _patched_has_auto)
            setattr(PaperStore, "get_auto_state", _patched_get_auto)

        before_manifests = {p.resolve() for p in out_dir.glob("run_*.json")}
        bt_argv = ["backtest_live_parity.py", "--manifest-dir", str(out_dir)]
        if symbols:
            bt_argv.extend(["--symbols", ",".join(symbols)])
        if flows:
            bt_argv.extend(["--flows", ",".join(flows)])
        if job.get("full"):
            bt_argv.append("--full")
        elif job.get("since_vn"):
            bt_argv.extend(["--since-vn", str(job["since_vn"])])
        elif job.get("days") is not None:
            bt_argv.extend(["--days", str(job["days"])])

        if bool(job.get("seed_carry_from_db")):
            bt_argv.append("--seed-carry-from-db")

        sys.argv = bt_argv
        rc = int(btlp.main() or 0)
        if rc != 0:
            return rc

        created = [p for p in out_dir.glob("run_*.json") if p.resolve() not in before_manifests]
        if not created:
            created = list(out_dir.glob("run_*.json"))
        if not created:
            raise FileNotFoundError(f"Worker finished without writing manifest in {out_dir}")

        latest_mp = sorted(created, key=lambda p: p.stat().st_mtime)[-1].resolve()
        m_data = json.loads(latest_mp.read_text(encoding="utf-8"))
        if job.get("locked_start_utc"):
            m_data["start_utc"] = str(job["locked_start_utc"])
        m_data["grid_point"] = {
            "point_id": job["point_id"],
            "param_name": job["param_name"],
            "param_value": job["param_value"],
            "flows": flows,
            "symbols": symbols,
            "overrides": overrides,
        }
        _write_json_atomic(latest_mp, m_data)
        return 0
    finally:
        sys.argv = old_argv
        btlp.ROOT = orig_root
        btlp.DEFAULT_MANIFEST_DIR = orig_manifest_dir
        setattr(btlp, "_load_experimental_configs", orig_load_exp)
        setattr(btlp, "get_symbol_profile", orig_get_prof)
        setattr(PaperStore, "has_symbol_auto_state", orig_has_auto)
        setattr(PaperStore, "get_auto_state", orig_get_auto)
        if old_env_root is None:
            os.environ.pop("RADARTRADING_ROOT", None)
        else:
            os.environ["RADARTRADING_ROOT"] = old_env_root
        if old_env_ws is None:
            os.environ.pop("RADAR_WORKSPACE_DIR", None)
        else:
            os.environ["RADAR_WORKSPACE_DIR"] = old_env_ws


def _execute_isolated_worker_job(job_path: Path) -> int:
    job = json.loads(job_path.read_text(encoding="utf-8"))
    return _execute_isolated_worker_job_dict(job)


def _find_point_manifest(point_dir: Path) -> Path | None:
    runs = sorted(point_dir.glob("run_*.json"), key=lambda p: p.stat().st_mtime)
    if runs:
        return runs[-1].resolve()
    others = [
        p.resolve()
        for p in sorted(point_dir.glob("*.json"), key=lambda p: p.stat().st_mtime)
        if p.name not in ("worker_job.json", "grid_summary.json", "referee_report.json")
    ]
    return others[-1] if others else None


def _export_shared_mmap_bundle(
    base_root: Path,
    tour_id: str,
    symbols: list[str],
    *,
    locked_start_utc: str | None,
    since_vn: str | None,
    is_full: bool,
    days: Any,
    target_dir: Path | None = None,
) -> Path | None:
    if not symbols:
        return None
    main_ohlcv_dir = resolve_main_ohlcv_dir(base_root)
    tune_ohlcv_dir = base_root / "data" / "tuning" / "ohlcv"
    tick_dir = base_root / "data" / "parquet_ticks"
    if not main_ohlcv_dir.exists() and not tune_ohlcv_dir.exists():
        return None
    try:
        if is_full:
            start_utc = pd.Timestamp("2026-08-15 00:00:00+00:00")
        elif locked_start_utc:
            start_utc = pd.Timestamp(str(locked_start_utc))
            start_utc = start_utc.tz_localize("UTC") if start_utc.tzinfo is None else start_utc.tz_convert("UTC")
        elif since_vn:
            start_utc = pd.Timestamp(datetime.strptime(str(since_vn), "%Y-%m-%d %H:%M").replace(tzinfo=VN_TZ)).tz_convert("UTC")
        elif days is not None:
            start_utc = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=float(days))
        else:
            start_utc = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=4.0)

        tensors_by_sym: dict[str, dict[str, Any]] = {}
        streams_by_sym: dict[str, Any] = {}
        for raw_sym in sorted({str(s).strip() for s in symbols if str(s).strip()}):
            sym_up = raw_sym.upper()
            rp = get_risk_profile(raw_sym)
            t_map, _, stream = load_merged_symbol_tensors(
                raw_sym,
                DEFAULT_BASE_TIMEFRAMES,
                start_utc,
                main_ohlcv_dir=main_ohlcv_dir,
                tuning_ohlcv_dir=tune_ohlcv_dir,
                parquet_ticks_dir=tick_dir,
                spread_cost=float(rp.spread_cost),
                slippage_cost=float(rp.slippage_cost),
            )
            if not t_map and stream.tick_msc.size == 0 and stream.sub_msc.size == 0:
                continue
            tensors_by_sym[sym_up] = t_map
            streams_by_sym[sym_up] = stream
        if not streams_by_sym:
            return None
        safe_tid = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(tour_id or "grid"))
        bundle_dir = (
            Path(target_dir).resolve()
            if target_dir is not None
            else (base_root / "scratch" / "vector_mmap" / f"{safe_tid}_{int(time.time() * 1000)}").resolve()
        )
        MmapBundle.export(
            bundle_dir,
            tensors_by_sym,
            streams_by_sym,
            start_utc_msc=int(start_utc.timestamp() * 1000),
        )
        return bundle_dir
    except Exception:
        return None


def _estimate_mmap_worker_ram_gb(symbols: Sequence[str]) -> float:
    for sym in symbols:
        up = str(sym).strip().upper()
        if any(k in up for k in HEAVY_TICK_SYMBOL_KEYWORDS):
            return MMAP_HEAVY_WORKER_RAM_GB
    return MMAP_LIGHT_WORKER_RAM_GB


def _normalize_rejected_scalar(val: Any) -> str:
    if isinstance(val, bool):
        return "true" if val else "false"
    if val is None:
        return "none"
    txt = str(val).strip()
    low = txt.lower()
    if low in ("true", "false", "none", "null"):
        return "none" if low == "null" else low
    try:
        num = float(txt)
        if math.isfinite(num):
            return f"{round(num, 6):g}"
    except ValueError:
        pass
    return low


def filter_rejected_grid_points(
    points: list[dict[str, Any]],
    base_root: Path,
    *,
    lookback_days: int = 90,
    now_utc: datetime | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    journal_path = base_root / "data" / "research" / "research_journal.jsonl"
    seed_path = base_root / "configs" / "flows_seed.json"
    if not journal_path.exists() or not seed_path.exists():
        return points, []
    try:
        from scripts import research_journal as rj

        entries, _ = rj.load_entries(journal_path)
        if not entries:
            return points, []
        current_cfgs, _, _ = rj.load_current_configs(seed_path=seed_path)
    except Exception:
        return points, []

    ref_now = now_utc or _now_utc()
    cutoff = ref_now - timedelta(days=max(1, int(lookback_days)))
    cur_hashes = {
        fid: rj.strategy_hash(cfg)
        for fid, cfg in current_cfgs.items()
        if isinstance(cfg, dict)
    }

    rejected_lookup: dict[tuple[str, str, str], str] = {}
    kv_re = re.compile(
        r"(?:([A-Za-z]\d{1,2})[\s.:]+)?([a-zA-Z_][a-zA-Z0-9_-]*)\s*=\s*(\[[^\]=]+\]|[^\s;)\]]+)"
    )
    alias_to_canon = {
        "displacement": "displacement_mult",
        "sl-buffer": "buffer_atr_mult",
        "sl_buffer": "buffer_atr_mult",
        "swing-left": "swing_left",
        "max-penetration": "max_penetration_atr",
        "max_penetration": "max_penetration_atr",
        "min-wick-ratio": "min_wick_body_ratio",
        "min_wick_ratio": "min_wick_body_ratio",
        "eqh-tolerance": "eqh_tolerance_atr",
        "eqh_tolerance": "eqh_tolerance_atr",
    }

    for entry in entries:
        if str(entry.get("verdict") or "").upper() != "REJECTED":
            continue
        ts_e = rj._parse_ts(entry.get("logged_at_utc"))
        if ts_e is None or ts_e < cutoff:
            continue
        tested_txt = str(entry.get("params_tested") or "").strip()
        if not tested_txt or "=" not in tested_txt:
            continue
        e_flows = [str(f).strip().upper() for f in (entry.get("flows") or []) if str(f).strip()]
        e_hashes = entry.get("config_hash") if isinstance(entry.get("config_hash"), dict) else {}
        same_hash_flows = [
            f for f in e_flows
            if f in cur_hashes and e_hashes.get(f) and str(e_hashes.get(f)) == cur_hashes[f]
        ]
        if not same_hash_flows:
            continue
        eid = str(entry.get("id") or "")
        for m in kv_re.finditer(tested_txt):
            explicit_fid = (m.group(1) or "").strip().upper()
            raw_param = m.group(2).strip()
            canon_param = alias_to_canon.get(raw_param.lower(), raw_param)
            raw_val_expr = m.group(3).strip()
            if raw_val_expr.startswith("[") and raw_val_expr.endswith("]"):
                raw_val_expr = raw_val_expr[1:-1]
            val_tokens = [tok.strip() for tok in raw_val_expr.split(",") if tok.strip() and "=" not in tok]
            target_fids = [explicit_fid] if explicit_fid else (same_hash_flows if len(same_hash_flows) == 1 else [])
            for v_tok in val_tokens:
                norm_val = _normalize_rejected_scalar(v_tok)
                for tfid in target_fids:
                    if tfid in same_hash_flows:
                        rejected_lookup.setdefault((tfid, canon_param, norm_val), eid)

    if not rejected_lookup:
        return points, []

    kept: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for pt in points:
        if pt.get("command") is not None:
            kept.append(pt)
            continue
        ov = pt.get("overrides") or {}
        if not isinstance(ov, dict) or len(ov) != 1:
            kept.append(pt)
            continue
        fid_only, upd_only = next(iter(ov.items()))
        if not isinstance(upd_only, dict) or len(upd_only) != 1:
            kept.append(pt)
            continue
        p_key, p_val = next(iter(upd_only.items()))
        canon_k = alias_to_canon.get(str(p_key).lower(), str(p_key))
        hit_eid = rejected_lookup.get((str(fid_only).upper(), canon_k, _normalize_rejected_scalar(p_val)))
        if hit_eid:
            skipped.append(
                {
                    "point_id": pt.get("point_id"),
                    "flow": str(fid_only).upper(),
                    "param_name": canon_k,
                    "param_value": p_val,
                    "rejected_journal_id": hit_eid,
                    "config_hash": cur_hashes.get(str(fid_only).upper()),
                }
            )
        else:
            kept.append(pt)
    return kept, skipped


def run_grid(
    spec_path: Path | str,
    *,
    root_dir: Path | str | None = None,
    max_workers: int | None = None,
    headroom_gb: float | None = None,
    poll_interval_sec: float = 0.08,
    ram_probe_fn: Callable[[], float] | None = None,
    in_memory: bool | None = None,
    skip_known_rejected: bool | None = None,
    mmap_dir: Path | str | None = None,
    persist_mmap: bool = False,
) -> dict[str, Any]:
    base_root = resolve_root_dir(root_dir)
    sp = Path(spec_path)
    sp = sp.resolve() if sp.is_absolute() else (base_root / sp).resolve()
    if not sp.exists() or not sp.is_file():
        raise FileNotFoundError(f"Grid spec file not found: {sp}")

    spec = json.loads(sp.read_text(encoding="utf-8"))
    if not isinstance(spec, dict):
        raise ValueError("Grid spec JSON must be an object.")

    catalog = get_flow_catalog_descriptors(base_root)
    all_flows, all_syms, points = _normalize_grid_points(spec, catalog)
    eff_skip_rejected = (
        bool(skip_known_rejected)
        if skip_known_rejected is not None
        else bool(spec.get("skip_known_rejected", True))
    )
    skipped_rejected: list[dict[str, Any]] = []
    if eff_skip_rejected and points:
        points, skipped_rejected = filter_rejected_grid_points(points, base_root)
    locked_start_utc, since_vn, is_full = _resolve_locked_window_args(spec)

    tour_id = str(spec.get("tournament_id") or f"grid_{_now_utc():%Y%m%dT%H%M%SZ}").strip()
    raw_grid_dir = spec.get("grid_dir")
    if raw_grid_dir:
        gp = Path(str(raw_grid_dir))
        grid_dir = gp.resolve() if gp.is_absolute() else (base_root / gp).resolve()
    else:
        grid_dir = (base_root / "scratch" / "tournaments" / tour_id / "grid").resolve()
    grid_dir.mkdir(parents=True, exist_ok=True)

    eff_headroom = max(
        DEFAULT_MIN_HEADROOM_GB,
        float(headroom_gb if headroom_gb is not None else (spec.get("headroom_gb") or DEFAULT_MIN_HEADROOM_GB)),
    )
    raw_cap = max_workers if max_workers is not None else (spec.get("max_workers") or MAX_PARALLEL_WORKERS)
    eff_max_cap = max(MIN_PARALLEL_WORKERS, min(MAX_PARALLEL_WORKERS, int(raw_cap)))

    probe = ram_probe_fn or get_available_physical_ram_gb
    init_mem_info = query_system_memory_gb() if ram_probe_fn is None else {
        "total_gb": None,
        "available_gb": round(float(probe()), 3),
        "source": "custom_probe",
    }
    init_avail_gb = float(init_mem_info["available_gb"])
    worst_worker_ram_gb = max((estimate_worker_ram_gb(pt["symbols"] or all_syms) for pt in points), default=HEAVY_WORKER_RAM_GB)
    initial_worker_limit = compute_memory_aware_worker_limit(
        init_avail_gb,
        worst_worker_ram_gb,
        headroom_gb=eff_headroom,
        max_workers_cap=eff_max_cap,
    )

    use_in_memory = bool(in_memory) if in_memory is not None else bool(spec.get("in_memory", False))
    all_builtin = all(pt["command"] is None for pt in points)
    execution_mode = "in_memory" if (use_in_memory and all_builtin) else "subprocess"
    cache_stats: dict[str, int] | None = None

    pending_queue = list(enumerate(points))
    active_procs: list[dict[str, Any]] = []
    completed_records: list[dict[str, Any]] = []
    ram_samples: list[float] = [round(init_avail_gb, 3)]
    peak_concurrent = 0
    throttle_events = 0

    if execution_mode == "in_memory":
        if str(WORKSPACE_ROOT / "scripts") not in sys.path:
            sys.path.insert(0, str(WORKSPACE_ROOT / "scripts"))
        import scripts.backtest_live_parity as btlp

        peak_concurrent = 1 if points else 0
        with _InMemoryBacktestCache(btlp) as mem_cache:
            for order_idx, next_pt in pending_queue:
                pt_dir = (grid_dir / next_pt["point_id"]).resolve()
                pt_dir.mkdir(parents=True, exist_ok=True)
                log_file = pt_dir / "worker.log"
                next_ram_gb = estimate_worker_ram_gb(next_pt["symbols"] or all_syms)
                cur_avail_gb = float(probe())
                ram_samples.append(round(cur_avail_gb, 3))
                job_dict = {
                    "root_dir": str(base_root),
                    "out_dir": str(pt_dir),
                    "point_id": next_pt["point_id"],
                    "param_name": next_pt["param_name"],
                    "param_value": next_pt["param_value"],
                    "flows": next_pt["flows"],
                    "symbols": next_pt["symbols"],
                    "overrides": next_pt["overrides"],
                    "locked_start_utc": locked_start_utc,
                    "since_vn": since_vn,
                    "full": is_full,
                    "days": spec.get("days"),
                    "seed_carry_from_db": bool(spec.get("seed_carry_from_db", False)),
                }
                _write_json_atomic(pt_dir / "worker_job.json", job_dict)
                started_mono = time.monotonic()
                out_buf = io.StringIO()
                err_buf = io.StringIO()
                rc = 0
                try:
                    with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
                        rc = int(_execute_isolated_worker_job_dict(job_dict))
                except Exception:
                    rc = 1
                    err_buf.write(traceback.format_exc())
                dur_sec = round(time.monotonic() - started_mono, 3)
                log_file.write_text(
                    out_buf.getvalue() + ("\n--- STDERR ---\n" + err_buf.getvalue() if err_buf.getvalue() else ""),
                    encoding="utf-8",
                )
                mp = _find_point_manifest(pt_dir) if rc == 0 else None
                completed_records.append(
                    {
                        "order_index": order_idx,
                        "point_id": next_pt["point_id"],
                        "param_name": next_pt["param_name"],
                        "param_value": next_pt["param_value"],
                        "flows": next_pt["flows"],
                        "symbols": next_pt["symbols"],
                        "worker_ram_est_gb": next_ram_gb,
                        "launched_avail_ram_gb": round(cur_avail_gb, 3),
                        "computed_limit_at_launch": 1,
                        "exit_code": int(rc),
                        "duration_sec": dur_sec,
                        "point_dir": str(pt_dir),
                        "manifest_path": str(mp) if mp is not None else None,
                        "log_path": str(log_file),
                    }
                )
            cache_stats = dict(mem_cache.stats)
        pending_queue = []

    shared_mmap_dir: Path | None = None
    owns_shared_mmap = False
    raw_mmap_arg = mmap_dir if mmap_dir is not None else spec.get("mmap_dir")
    eff_persist_mmap = bool(persist_mmap) or bool(spec.get("persist_mmap", False))
    if execution_mode == "subprocess" and all_builtin and points and bool(spec.get("shared_mmap", True)):
        if raw_mmap_arg:
            cand_mmap = Path(str(raw_mmap_arg))
            cand_mmap = cand_mmap.resolve() if cand_mmap.is_absolute() else (base_root / cand_mmap).resolve()
            if (cand_mmap / "manifest.json").exists():
                shared_mmap_dir = cand_mmap
                owns_shared_mmap = False
            else:
                exported_dir = _export_shared_mmap_bundle(
                    base_root,
                    tour_id,
                    all_syms,
                    locked_start_utc=locked_start_utc,
                    since_vn=since_vn,
                    is_full=is_full,
                    days=spec.get("days"),
                    target_dir=cand_mmap,
                )
                shared_mmap_dir = exported_dir
                owns_shared_mmap = not eff_persist_mmap
        else:
            shared_mmap_dir = _export_shared_mmap_bundle(
                base_root,
                tour_id,
                all_syms,
                locked_start_utc=locked_start_utc,
                since_vn=since_vn,
                is_full=is_full,
                days=spec.get("days"),
            )
            owns_shared_mmap = not eff_persist_mmap

    try:
      while pending_queue or active_procs:
        still_running: list[dict[str, Any]] = []
        for slot in active_procs:
            proc: subprocess.Popen[str] = slot["proc"]
            rc = proc.poll()
            if rc is None:
                still_running.append(slot)
                continue
            log_fh = slot.get("log_fh")
            if log_fh is not None:
                try:
                    log_fh.close()
                except Exception:
                    pass
                slot["log_fh"] = None
            dur_sec = round(time.monotonic() - float(slot["started_mono"]), 3)
            mp = _find_point_manifest(slot["point_dir"]) if rc == 0 else None
            if rc == 0 and mp is not None:
                try:
                    m_obj = json.loads(mp.read_text(encoding="utf-8"))
                    if "grid_point" not in m_obj:
                        m_obj["grid_point"] = {
                            "point_id": slot["point"]["point_id"],
                            "param_name": slot["point"]["param_name"],
                            "param_value": slot["point"]["param_value"],
                            "flows": slot["point"]["flows"],
                            "symbols": slot["point"]["symbols"],
                            "overrides": slot["point"]["overrides"],
                        }
                        _write_json_atomic(mp, m_obj)
                except Exception:
                    pass
            completed_records.append(
                {
                    "order_index": slot["order_index"],
                    "point_id": slot["point"]["point_id"],
                    "param_name": slot["point"]["param_name"],
                    "param_value": slot["point"]["param_value"],
                    "flows": slot["point"]["flows"],
                    "symbols": slot["point"]["symbols"],
                    "worker_ram_est_gb": slot["worker_ram_gb"],
                    "launched_avail_ram_gb": slot["launched_avail_ram_gb"],
                    "computed_limit_at_launch": slot["limit_at_launch"],
                    "exit_code": int(rc),
                    "duration_sec": dur_sec,
                    "point_dir": str(slot["point_dir"]),
                    "manifest_path": str(mp) if mp is not None else None,
                    "log_path": str(slot["log_file"]),
                }
            )
        active_procs = still_running

        launched_in_tick = False
        while pending_queue:
            order_idx, next_pt = pending_queue[0]
            next_ram_gb = (
                _estimate_mmap_worker_ram_gb(next_pt["symbols"] or all_syms)
                if shared_mmap_dir is not None
                else estimate_worker_ram_gb(next_pt["symbols"] or all_syms)
            )
            cur_avail_gb = float(probe())
            ram_samples.append(round(cur_avail_gb, 3))
            live_limit = compute_memory_aware_worker_limit(
                cur_avail_gb,
                next_ram_gb,
                headroom_gb=eff_headroom,
                max_workers_cap=eff_max_cap,
            )

            now_mono = time.monotonic()
            unfaulted_reserved_gb = sum(
                float(s["worker_ram_gb"])
                for s in active_procs
                if (now_mono - float(s["started_mono"])) < UNFAULTED_WORKER_GRACE_SEC
            )
            projected_free_after_spawn = cur_avail_gb - unfaulted_reserved_gb - next_ram_gb

            can_spawn = False
            if len(active_procs) == 0:
                can_spawn = True
            elif len(active_procs) < live_limit and projected_free_after_spawn >= eff_headroom:
                can_spawn = True
            else:
                throttle_events += 1

            if not can_spawn:
                break

            pending_queue.pop(0)
            pt_dir = (grid_dir / next_pt["point_id"]).resolve()
            pt_dir.mkdir(parents=True, exist_ok=True)
            log_file = pt_dir / "worker.log"

            env = dict(os.environ)
            env["RADARTRADING_ROOT"] = str(base_root)
            env["RADAR_WORKSPACE_DIR"] = str(base_root)
            env["PYTHONIOENCODING"] = "utf-8"
            if shared_mmap_dir is not None:
                env[VECTOR_MMAP_ENV_VAR] = str(shared_mmap_dir)

            if next_pt["command"] is not None:
                fmt_vars = {
                    "out_dir": str(pt_dir),
                    "grid_dir": str(grid_dir),
                    "root_dir": str(base_root),
                    "point_id": str(next_pt["point_id"]),
                    "param_name": str(next_pt["param_name"]),
                    "param_value": str(next_pt["param_value"]),
                    "start_utc": str(locked_start_utc or ""),
                    "since_vn": str(since_vn or ""),
                }
                cmd = [part.format(**fmt_vars) for part in next_pt["command"]]
            else:
                job_file = pt_dir / "worker_job.json"
                _write_json_atomic(
                    job_file,
                    {
                        "root_dir": str(base_root),
                        "out_dir": str(pt_dir),
                        "point_id": next_pt["point_id"],
                        "param_name": next_pt["param_name"],
                        "param_value": next_pt["param_value"],
                        "flows": next_pt["flows"],
                        "symbols": next_pt["symbols"],
                        "overrides": next_pt["overrides"],
                        "locked_start_utc": locked_start_utc,
                        "since_vn": since_vn,
                        "full": is_full,
                        "days": spec.get("days"),
                        "seed_carry_from_db": bool(spec.get("seed_carry_from_db", False)),
                    },
                )
                cmd = [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "_worker",
                    "--job",
                    str(job_file),
                ]

            log_file.parent.mkdir(parents=True, exist_ok=True)
            log_fh = log_file.open("w", encoding="utf-8", errors="replace")
            try:
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(base_root),
                    env=env,
                    stdout=log_fh,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                )
            except Exception:
                log_fh.close()
                raise
            active_procs.append(
                {
                    "order_index": order_idx,
                    "point": next_pt,
                    "point_dir": pt_dir,
                    "log_file": log_file,
                    "log_fh": log_fh,
                    "proc": proc,
                    "worker_ram_gb": next_ram_gb,
                    "launched_avail_ram_gb": round(cur_avail_gb, 3),
                    "limit_at_launch": live_limit,
                    "started_mono": time.monotonic(),
                }
            )
            peak_concurrent = max(peak_concurrent, len(active_procs))
            launched_in_tick = True

        if active_procs and not launched_in_tick:
            time.sleep(max(0.01, float(poll_interval_sec)))
    finally:
        for slot in active_procs:
            proc = slot.get("proc")
            if proc is not None and proc.poll() is None:
                try:
                    proc.terminate()
                except Exception:
                    pass
        for slot in active_procs:
            proc = slot.get("proc")
            if proc is not None and proc.poll() is None:
                try:
                    proc.wait(timeout=3.0)
                except Exception:
                    try:
                        proc.kill()
                        proc.wait(timeout=2.0)
                    except Exception:
                        pass
            log_fh = slot.get("log_fh")
            if log_fh is not None:
                try:
                    log_fh.close()
                except Exception:
                    pass
                slot["log_fh"] = None
        if shared_mmap_dir is not None and owns_shared_mmap:
            MmapBundle.cleanup(shared_mmap_dir)

    completed_records.sort(key=lambda r: int(r["order_index"]))
    failed = [r for r in completed_records if int(r["exit_code"]) != 0 or not r["manifest_path"]]

    summary = {
        "schema_version": 1,
        "tournament_id": tour_id,
        "generated_at_utc": _now_iso(),
        "spec_path": str(sp),
        "grid_dir": str(grid_dir),
        "locked_start_utc": locked_start_utc,
        "since_vn": since_vn,
        "flows": all_flows,
        "symbols": all_syms,
        "execution_mode": execution_mode,
        "in_memory_cache": cache_stats,
        "memory_semaphore": {
            "source": init_mem_info.get("source"),
            "initial_available_ram_gb": round(init_avail_gb, 3),
            "min_available_ram_gb": min(ram_samples) if ram_samples else round(init_avail_gb, 3),
            "max_available_ram_gb": max(ram_samples) if ram_samples else round(init_avail_gb, 3),
            "headroom_gb": eff_headroom,
            "worst_worker_ram_est_gb": worst_worker_ram_gb,
            "initial_safe_worker_limit": initial_worker_limit,
            "max_workers_cap": eff_max_cap,
            "peak_concurrent_workers": peak_concurrent,
            "throttle_wait_ticks": throttle_events,
        },
        "total_points": len(completed_records),
        "succeeded_points": len(completed_records) - len(failed),
        "failed_points": len(failed),
        "skipped_known_rejected_count": len(skipped_rejected),
        "skipped_known_rejected": skipped_rejected,
        "shared_mmap_dir": str(shared_mmap_dir) if (shared_mmap_dir is not None and not owns_shared_mmap) else None,
        "all_succeeded": len(failed) == 0,
        "points": completed_records,
    }
    summary_path = grid_dir / "grid_summary.json"
    _write_json_atomic(summary_path, summary)
    summary["summary_path"] = str(summary_path)
    return summary


def _extract_param_from_snapshots(
    manifests: list[tuple[Path, dict[str, Any]]],
    flows: set[str] | None,
    explicit_param_name: str | None,
) -> list[dict[str, Any]]:
    extracted_configs: list[dict[str, Any]] = []
    for _, payload in manifests:
        snap = payload.get("config_snapshot") or {}
        exp_map = snap.get("experimental_flows") or {}
        sym_map = snap.get("symbols") or {}
        flat: dict[str, Any] = {}
        for fid, cfg_d in exp_map.items():
            if flows and str(fid).upper() not in flows:
                continue
            if isinstance(cfg_d, dict):
                for k, v in cfg_d.items():
                    if isinstance(v, (int, float)) and not isinstance(v, bool):
                        flat[k] = float(v)
        for _, slots_d in sym_map.items():
            if not isinstance(slots_d, dict):
                continue
            for fid, cfg_d in slots_d.items():
                if flows and str(fid).upper() not in flows:
                    continue
                if isinstance(cfg_d, dict):
                    for k, v in cfg_d.items():
                        if isinstance(v, (int, float)) and not isinstance(v, bool):
                            flat[k] = float(v)
        extracted_configs.append(flat)

    chosen_param = explicit_param_name
    if not chosen_param and extracted_configs:
        all_keys = sorted({k for d in extracted_configs for k in d})
        varying = [
            k
            for k in all_keys
            if len({d.get(k) for d in extracted_configs if k in d}) >= 2
        ]
        if len(varying) == 1:
            chosen_param = varying[0]

    discovered: list[dict[str, Any]] = []
    num_re = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)[=_](-?\d+(?:\.\d+)?)|(-?\d+(?:\.\d+)?)")
    for idx, (mp, payload) in enumerate(manifests):
        gp = payload.get("grid_point")
        if isinstance(gp, dict) and gp.get("param_value") is not None:
            discovered.append(
                {
                    "point_id": str(gp.get("point_id") or mp.stem),
                    "param_name": str(gp.get("param_name") or chosen_param or "param"),
                    "param_value": float(gp["param_value"]),
                    "manifest_path": mp,
                }
            )
            continue
        if chosen_param and chosen_param in extracted_configs[idx]:
            val = float(extracted_configs[idx][chosen_param])
            discovered.append(
                {
                    "point_id": mp.parent.name if mp.parent.name != mp.parents[1].name else mp.stem,
                    "param_name": chosen_param,
                    "param_value": val,
                    "manifest_path": mp,
                }
            )
            continue

        label_target = f"{mp.parent.name}_{mp.stem}"
        matches = list(num_re.finditer(label_target))
        if not matches:
            raise ValueError(
                f"Cannot infer numeric parameter value for manifest {mp}. Include 'grid_point' metadata or use run-grid."
            )
        named_matches = [m for m in matches if m.group(1) and m.group(1).lower() not in ("pt", "run", "v", "schema")]
        pick = named_matches[-1] if named_matches else matches[-1]
        p_name = chosen_param or (pick.group(1) if pick.group(1) else "param")
        p_val = float(pick.group(2) if pick.group(2) is not None else pick.group(3))
        discovered.append(
            {
                "point_id": mp.stem,
                "param_name": p_name,
                "param_value": p_val,
                "manifest_path": mp,
            }
        )
    return discovered


def _discover_grid_candidates(
    grid_dir: Path,
    *,
    flows: set[str] | None,
    param_name: str | None,
) -> list[dict[str, Any]]:
    summary_file = grid_dir / "grid_summary.json"
    if summary_file.exists():
        s_data = json.loads(summary_file.read_text(encoding="utf-8"))
        pts = s_data.get("points") or []
        out: list[dict[str, Any]] = []
        for pt in pts:
            mp_raw = pt.get("manifest_path")
            if not mp_raw:
                continue
            mp = Path(str(mp_raw))
            if not mp.is_absolute():
                mp = (grid_dir / mp).resolve()
            if not mp.exists():
                continue
            p_name = str(pt.get("param_name") or param_name or "param")
            if param_name and p_name != param_name:
                continue
            out.append(
                {
                    "point_id": str(pt.get("point_id") or mp.stem),
                    "param_name": p_name,
                    "param_value": float(pt["param_value"]),
                    "manifest_path": mp.resolve(),
                }
            )
        if out:
            return out

    ignore_names = {"grid_summary.json", "referee_report.json", "worker_job.json", "scout_briefs.json"}
    manifest_files: list[tuple[Path, dict[str, Any]]] = []
    for jf in sorted(grid_dir.rglob("*.json")):
        if jf.name in ignore_names:
            continue
        try:
            obj = json.loads(jf.read_text(encoding="utf-8"))
        except Exception:
            continue
        if isinstance(obj, dict) and isinstance(obj.get("trades"), list):
            manifest_files.append((jf.resolve(), obj))

    if not manifest_files:
        raise FileNotFoundError(f"No candidate backtest manifests found in {grid_dir}")

    discovered = _extract_param_from_snapshots(manifest_files, flows, param_name)
    if param_name:
        discovered = [d for d in discovered if d["param_name"] == param_name]
    return discovered


def evaluate_plateau_series(evaluated_points: list[dict[str, Any]], *, min_span: int = MIN_PLATEAU_SPAN) -> list[dict[str, Any]]:
    ordered = sorted(evaluated_points, key=lambda item: float(item["param_value"]))
    deduped: list[dict[str, Any]] = []
    for item in ordered:
        if deduped and abs(float(deduped[-1]["param_value"]) - float(item["param_value"])) <= 1e-12:
            raise ValueError(
                f"Duplicate numeric parameter value {item['param_value']} for '{item['param_name']}' in grid."
            )
        deduped.append(dict(item))

    m = len(deduped)
    member_flags: list[bool] = []
    for pt in deduped:
        ab = pt["ab_comparison"]
        window_ok = bool(pt["window_aligned"])
        no_tail_creep = bool(
            ab["no_new_tail_sl_creep"] if "no_new_tail_sl_creep" in ab else ab["sl_drift"]["no_new_tail_sl_creep"]
        )
        is_member = bool(
            window_ok
            and ab["net_r_improved"]
            and ab["max_dd_ok"]
            and ab["rejected_expectancy_negative"]
            and no_tail_creep
        )
        member_flags.append(is_member)

    span_bounds: list[tuple[int, int, int]] = [(0, -1, 0) for _ in range(m)]
    idx = 0
    while idx < m:
        if not member_flags[idx]:
            idx += 1
            continue
        end_idx = idx
        while end_idx + 1 < m and member_flags[end_idx + 1]:
            end_idx += 1
        span_len = end_idx - idx + 1
        for k in range(idx, end_idx + 1):
            span_bounds[k] = (idx, end_idx, span_len)
        idx = end_idx + 1

    for k, pt in enumerate(deduped):
        ab = pt["ab_comparison"]
        s_idx, e_idx, span_len = span_bounds[k]
        left_dnet = float(deduped[k - 1]["ab_comparison"]["delta_net_r"]) if k > 0 else None
        right_dnet = float(deduped[k + 1]["ab_comparison"]["delta_net_r"]) if k + 1 < m else None
        left_ok = member_flags[k - 1] if k > 0 else False
        right_ok = member_flags[k + 1] if k + 1 < m else False

        both_neighbors_negative = (
            k > 0
            and k + 1 < m
            and (left_dnet is not None and left_dnet <= 0.0)
            and (right_dnet is not None and right_dnet <= 0.0)
        )
        isolated_single_peak = bool(ab["net_r_improved"]) and (not left_ok) and (not right_ok)

        if m < int(min_span):
            plateau_pass = False
            if both_neighbors_negative or (m == 2 and isolated_single_peak):
                plateau_status = "REJECTED_SPIKE"
            else:
                plateau_status = "INSUFFICIENT_GRID_POINTS"
        elif member_flags[k] and span_len >= int(min_span):
            plateau_pass = True
            plateau_status = "PLATEAU_PASS"
        else:
            plateau_pass = False
            if bool(ab["net_r_improved"]) and (both_neighbors_negative or isolated_single_peak or span_len <= 1):
                plateau_status = "REJECTED_SPIKE"
            elif member_flags[k] and span_len < int(min_span):
                plateau_status = "REJECTED_NARROW_PLATEAU"
            else:
                plateau_status = "REJECTED_BASE_GATES"

        if span_len > 0:
            span_vals = [float(deduped[j]["param_value"]) for j in range(s_idx, e_idx + 1)]
            span_dnets = [float(deduped[j]["ab_comparison"]["delta_net_r"]) for j in range(s_idx, e_idx + 1)]
            plateau_range: list[float] | None = [span_vals[0], span_vals[-1]]
            plateau_mean_dnet = round(sum(span_dnets) / len(span_dnets), 3)
        else:
            plateau_range = None
            plateau_mean_dnet = 0.0

        window_ok = bool(pt["window_aligned"])
        no_tail_creep = bool(
            ab["no_new_tail_sl_creep"] if "no_new_tail_sl_creep" in ab else ab["sl_drift"]["no_new_tail_sl_creep"]
        )
        tick_cov_ok = bool(pt.get("tick_coverage_ok", True))
        all_5_pass = bool(window_ok and ab["all_gates_passed"] and no_tail_creep and plateau_pass and tick_cov_ok)

        failed_gates: list[str] = []
        if not window_ok:
            failed_gates.append("start_utc_window_mismatch")
        if not ab["net_r_improved"]:
            failed_gates.append("gate_1_net_r_improved")
        if not ab["max_dd_ok"]:
            failed_gates.append("gate_2_max_dd_ok")
        if not ab["rejected_expectancy_negative"]:
            failed_gates.append("gate_3_rejected_expectancy_negative")
        if not ab["walk_forward_stable"]:
            failed_gates.append("gate_4_walk_forward_stable")
        if not no_tail_creep:
            failed_gates.append("gate_no_new_tail_sl_creep")
        if not plateau_pass:
            failed_gates.append(f"gate_5_plateau ({plateau_status})")
        if not tick_cov_ok:
            failed_gates.append(
                f"gate_scalp_tick_coverage ({float(pt.get('tick_coverage_pct', 0.0)):.1f}%, "
                f"tick_n={int(pt.get('tick_n', 0))})"
            )

        if all_5_pass:
            verdict = "APPROVED"
        elif not tick_cov_ok and bool(window_ok and ab["all_gates_passed"] and no_tail_creep and plateau_pass):
            verdict = "REJECTED_LOW_TICK_COVERAGE"
        elif plateau_status == "REJECTED_SPIKE":
            verdict = "REJECTED_SPIKE"
        else:
            verdict = "REJECTED"

        pt["grid_index"] = k
        pt["grid_size"] = m
        pt["plateau_member_ok"] = member_flags[k]
        pt["contiguous_span_len"] = span_len
        pt["plateau_range"] = plateau_range
        pt["plateau_mean_delta_net_r"] = plateau_mean_dnet
        pt["left_neighbor_delta_net_r"] = left_dnet
        pt["right_neighbor_delta_net_r"] = right_dnet
        pt["plateau_gate_passed"] = plateau_pass
        pt["plateau_status"] = plateau_status
        pt["all_4_standard_gates_passed"] = bool(ab["all_gates_passed"] and window_ok)
        pt["all_5_gates_passed"] = all_5_pass
        pt["verdict"] = verdict
        pt["failed_gates"] = failed_gates

    return deduped


def render_referee_markdown(report: dict[str, Any]) -> str:
    flows_lbl = ", ".join(report["flows"]) if report.get("flows") else "ALL"
    winner = report.get("recommended_winner")
    lines: list[str] = [
        "# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)",
        "",
        f"- **Thời điểm chấm (UTC):** `{report['generated_at_utc']}`",
        f"- **Baseline Manifest:** `{report['baseline_path']}`",
        f"- **Grid Directory:** `{report['grid_dir']}`",
        f"- **Luồng đánh giá:** `{flows_lbl}`",
        f"- **Tổng số điểm lưới:** `{report['total_candidates']}` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `{report['approved_count']}` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `{report['rejected_spike_count']}`",
    ]
    if winner is not None:
        lines.append(
            f"- **Ứng viên Khuyến nghị Số 1:** `{winner['param_name']} = {winner['param_value']:g}` "
            f"(`dNet={winner['delta_net_r']:+.2f}R`, `dMaxDD={winner['delta_mdd_r']:+.2f}R`, "
            f"`RejExp={winner['rejected_exp_r']:+.3f}R`, dải bình nguyên `{winner['contiguous_span_len']}` điểm `{winner['plateau_range']}`)"
        )
    else:
        lines.append("- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._")

    for p_name, series in (report.get("parameter_grids") or {}).items():
        lines.extend(
            [
                "",
                f"## Lưới Tham số `{p_name}` (Sắp xếp tăng dần $p_1 < p_2 < \\dots < p_m$)",
                "",
                "| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |",
                "| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
            ]
        )
        for pt in series:
            ab = pt["ab_comparison"]
            cm = ab["candidate"]
            wf_txt = "PASS" if ab["walk_forward_stable"] else "FAIL"
            c_dr = ab["sl_drift"]["candidate"]
            creep_ok = bool(ab.get("no_new_tail_sl_creep", ab["sl_drift"]["no_new_tail_sl_creep"]))
            drift_txt = (
                f"{'PASS' if creep_ok else 'FAIL'}:{c_dr['drift_status']} "
                f"({c_dr['prior_sl_pct']:.0f}%->{c_dr['tail_sl_pct']:.0f}%)"
            )
            rej_txt = (
                "0 rem"
                if int(ab["removed"]["n"]) == 0
                else f"{float(ab['removed']['exp_r']):+.3f}R"
            )
            tick_cov_pct = float(pt.get("tick_coverage_pct", cm.get("tick_coverage_pct", 0.0)))
            tick_cov_ok = bool(pt.get("tick_coverage_ok", True))
            tick_txt = f"{tick_cov_pct:.0f}%" if tick_cov_ok else f"{tick_cov_pct:.0f}% (LOW)"
            lines.append(
                f"| `{pt['param_value']:g}` | {cm['n']} | `{tick_txt}` | `{cm['net_r']:+.2f}R` | `{ab['delta_net_r']:+.2f}R` | "
                f"`{cm['pf']:.2f}` | `{cm['mdd_r']:.2f}R` | `{rej_txt}` | `{wf_txt}` | `{drift_txt}` | "
                f"{pt['contiguous_span_len']} | `{pt['plateau_status']}` | **{pt['verdict']}** |"
            )

    lines.extend(
        [
            "",
            "## Bảng Xếp hạng Tổng hợp (Leaderboard)",
            "",
            "| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |",
            "| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
    )
    for rank_idx, item in enumerate(report.get("leaderboard") or [], start=1):
        sl_col = f"{'PASS' if item['no_new_tail_sl_creep'] else 'FAIL'}:{item['candidate_sl_drift_status']}"
        lines.append(
            f"| {rank_idx} | `{item['param_name']}` | `{item['param_value']:g}` | `{item['delta_net_r']:+.2f}R` | "
            f"`{item['plateau_mean_delta_net_r']:+.2f}R` | `{item['delta_mdd_r']:+.2f}R` | "
            f"`{item['saved_sl']} / {item['clipped_win']}` | `{sl_col}` | `{item['plateau_status']}` | **{item['verdict']}** |"
        )

    return "\n".join(lines) + "\n"


def run_referee(
    baseline_path: Path | str,
    grid_dir: Path | str,
    *,
    flows: set[str] | Sequence[str] | str | None = None,
    param_name: str | None = None,
    min_plateau_span: int = MIN_PLATEAU_SPAN,
    min_scalp_tick_coverage_pct: float = DEFAULT_MIN_SCALP_TICK_COVERAGE_PCT,
    min_scalp_tick_trades: int = DEFAULT_MIN_SCALP_TICK_TRADES,
    out_json: Path | str | None = None,
    out_md: Path | str | None = None,
    root_dir: Path | str | None = None,
) -> dict[str, Any]:
    if int(min_plateau_span) < 3:
        raise ValueError("min_plateau_span must be >= 3 per AGENTS.md Plateau Gate.")
    base_root = resolve_root_dir(root_dir)
    bp = Path(baseline_path)
    bp = bp.resolve() if bp.is_absolute() else (base_root / bp).resolve()
    if not bp.exists() or not bp.is_file():
        raise FileNotFoundError(f"Baseline manifest not found: {bp}")

    gd = Path(grid_dir)
    gd = gd.resolve() if gd.is_absolute() else (base_root / gd).resolve()
    if not gd.exists() or not gd.is_dir():
        raise FileNotFoundError(f"Grid directory not found: {gd}")

    if isinstance(flows, str):
        flows_set = {f.strip().upper() for f in flows.split(",") if f.strip()} or None
    elif flows is not None:
        flows_set = {str(f).strip().upper() for f in flows if str(f).strip()} or None
    else:
        flows_set = None

    roster_flows = get_flows_roster_ssot(root_dir=base_root).get("flows") or {}
    raw_candidates = _discover_grid_candidates(gd, flows=flows_set, param_name=param_name)

    eval_flow_ids: set[str] = set(flows_set or ())
    if not eval_flow_ids:
        for cand in raw_candidates:
            try:
                m_obj = json.loads(Path(cand["manifest_path"]).read_text(encoding="utf-8"))
                for tr in m_obj.get("trades") or []:
                    fid_t = str(tr.get("flow_id") or "").strip().upper()
                    if fid_t:
                        eval_flow_ids.add(fid_t)
            except Exception:
                pass

    scalp_flows_in_eval: list[str] = []
    for fid_e in sorted(eval_flow_ids):
        r_entry = roster_flows.get(fid_e)
        if r_entry is None:
            continue
        trig_e = str((r_entry.get("timeframes") or {}).get("trigger_tf") or "").strip().lower()
        if trig_e in SCALP_TRIGGER_TIMEFRAMES:
            scalp_flows_in_eval.append(fid_e)
    is_scalp_eval = len(scalp_flows_in_eval) > 0

    grouped_raw: dict[str, list[dict[str, Any]]] = {}
    for cand in raw_candidates:
        cmp_res = compare_manifests_programmatic(bp, cand["manifest_path"], flows=flows_set)
        b_start = cmp_res.get("baseline_start_utc")
        c_start = cmp_res.get("candidate_start_utc")
        window_ok = bool(b_start == c_start)
        cand_n = int(cmp_res["candidate"]["n"])
        cand_tick_n = int(cmp_res["candidate"].get("tick_n", 0))
        cand_tick_cov_pct = float(cmp_res["candidate"].get("tick_coverage_pct", 0.0))
        tick_cov_ok = True
        if is_scalp_eval and cand_n >= int(min_scalp_tick_trades):
            tick_cov_ok = (
                cand_tick_cov_pct >= float(min_scalp_tick_coverage_pct)
                and cand_tick_n >= int(min_scalp_tick_trades)
            )
        grouped_raw.setdefault(str(cand["param_name"]), []).append(
            {
                "point_id": cand["point_id"],
                "param_name": str(cand["param_name"]),
                "param_value": float(cand["param_value"]),
                "manifest_path": str(cand["manifest_path"]),
                "window_aligned": window_ok,
                "is_scalp_tf": is_scalp_eval,
                "tick_n": cand_tick_n,
                "tick_coverage_pct": cand_tick_cov_pct,
                "tick_coverage_ok": tick_cov_ok,
                "ab_comparison": cmp_res,
            }
        )

    evaluated_grids: dict[str, list[dict[str, Any]]] = {}
    flat_items: list[dict[str, Any]] = []
    for p_name, pts in sorted(grouped_raw.items()):
        series = evaluate_plateau_series(pts, min_span=int(min_plateau_span))
        evaluated_grids[p_name] = series
        for pt in series:
            ab = pt["ab_comparison"]
            flat_items.append(
                {
                    "point_id": pt["point_id"],
                    "param_name": pt["param_name"],
                    "param_value": pt["param_value"],
                    "manifest_path": pt["manifest_path"],
                    "verdict": pt["verdict"],
                    "all_5_gates_passed": pt["all_5_gates_passed"],
                    "all_4_standard_gates_passed": pt["all_4_standard_gates_passed"],
                    "plateau_gate_passed": pt["plateau_gate_passed"],
                    "plateau_status": pt["plateau_status"],
                    "contiguous_span_len": pt["contiguous_span_len"],
                    "plateau_range": pt["plateau_range"],
                    "plateau_mean_delta_net_r": pt["plateau_mean_delta_net_r"],
                    "delta_net_r": ab["delta_net_r"],
                    "delta_mdd_r": ab["delta_mdd_r"],
                    "candidate_net_r": ab["candidate"]["net_r"],
                    "candidate_pf": ab["candidate"]["pf"],
                    "candidate_mdd_r": ab["candidate"]["mdd_r"],
                    "candidate_n": ab["candidate"]["n"],
                    "tick_n": int(pt.get("tick_n", 0)),
                    "tick_coverage_pct": float(pt.get("tick_coverage_pct", 0.0)),
                    "tick_coverage_ok": bool(pt.get("tick_coverage_ok", True)),
                    "saved_sl": ab["removed"]["saved_sl"],
                    "clipped_win": ab["removed"]["clipped_win"],
                    "rejected_exp_r": ab["removed"]["exp_r"],
                    "walk_forward_stable": ab["walk_forward_stable"],
                    "no_new_tail_sl_creep": ab["sl_drift"]["no_new_tail_sl_creep"],
                    "candidate_sl_drift_status": ab["sl_drift"]["candidate"]["drift_status"],
                    "candidate_sl_drift_badge": ab["sl_drift"]["candidate"].get("badge", ""),
                    "failed_gates": pt["failed_gates"],
                }
            )

    leaderboard = sorted(
        flat_items,
        key=lambda item: (
            1 if item["all_5_gates_passed"] else 0,
            1 if item["plateau_gate_passed"] else 0,
            int(item["contiguous_span_len"]),
            float(item["plateau_mean_delta_net_r"]),
            float(item["delta_net_r"]),
            -float(item["delta_mdd_r"]),
        ),
        reverse=True,
    )

    approved = [it for it in leaderboard if it["all_5_gates_passed"]]
    rejected_spikes = [it for it in leaderboard if it["plateau_status"] == "REJECTED_SPIKE"]

    json_out_p = (
        (Path(out_json).resolve() if Path(out_json).is_absolute() else (base_root / out_json).resolve())
        if out_json is not None
        else (gd / "referee_report.json").resolve()
    )
    md_out_p = (
        (Path(out_md).resolve() if Path(out_md).is_absolute() else (base_root / out_md).resolve())
        if out_md is not None
        else (gd / "referee_leaderboard.md").resolve()
    )

    report: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": _now_iso(),
        "baseline_path": str(bp),
        "grid_dir": str(gd),
        "flows": sorted(flows_set) if flows_set else None,
        "min_plateau_span": int(min_plateau_span),
        "total_candidates": len(leaderboard),
        "approved_count": len(approved),
        "rejected_spike_count": len(rejected_spikes),
        "recommended_winner": approved[0] if approved else None,
        "leaderboard": leaderboard,
        "parameter_grids": evaluated_grids,
        "out_json_path": str(json_out_p),
        "out_md_path": str(md_out_p),
    }

    from tools.radartrading_ops.file_io import atomic_write_text

    _write_json_atomic(json_out_p, report)
    atomic_write_text(md_out_p, render_referee_markdown(report))
    return report


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="quant_tournament_harness.py")
    parser.add_argument("--root-dir", default=None)
    sub = parser.add_subparsers(dest="subcmd", required=True)

    p_scout = sub.add_parser("scout")
    p_scout.add_argument("--manifest", required=True)
    p_scout.add_argument("--top", type=int, default=6)
    p_scout.add_argument("--tournament-id", default=None)
    p_scout.add_argument("--out", default=None)
    p_scout.add_argument("--min-trades", type=int, default=15)
    p_scout.add_argument("--min-pf", type=float, default=1.30)
    p_scout.add_argument("--max-dd-r", type=float, default=6.5)
    p_scout.add_argument("--include-disabled", action="store_true")

    p_grid = sub.add_parser("run-grid")
    p_grid.add_argument("--spec", required=True)
    p_grid.add_argument("--max-workers", type=int, default=None)
    p_grid.add_argument("--headroom-gb", type=float, default=None)
    p_grid.add_argument("--in-memory", action="store_true", default=None)
    p_grid.add_argument("--include-known-rejected", action="store_true")
    p_grid.add_argument("--mmap-dir", default=None)
    p_grid.add_argument("--persist-mmap", action="store_true")

    p_ref = sub.add_parser("referee")
    p_ref.add_argument("--baseline", required=True)
    p_ref.add_argument("--grid-dir", required=True)
    p_ref.add_argument("--flows", default=None)
    p_ref.add_argument("--param-name", default=None)
    p_ref.add_argument("--min-plateau-span", type=int, default=MIN_PLATEAU_SPAN)
    p_ref.add_argument("--out-json", default=None)
    p_ref.add_argument("--out-md", default=None)

    p_worker = sub.add_parser("_worker")
    p_worker.add_argument("--job", required=True)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    eff_root = Path(args.root_dir).resolve() if args.root_dir else None

    if args.subcmd == "_worker":
        return _execute_isolated_worker_job(Path(args.job).resolve())

    if args.subcmd == "scout":
        res = run_scout(
            args.manifest,
            top_k=int(args.top),
            tournament_id=args.tournament_id,
            out_path=args.out,
            root_dir=eff_root,
            min_trades=int(args.min_trades),
            min_pf=float(args.min_pf),
            max_dd_r=float(args.max_dd_r),
            include_disabled=bool(args.include_disabled),
        )
        fams = ", ".join(f"{k}({len(v['flows'])})" for k, v in res["poi_family_groups"].items())
        print(
            f"=== QUANT TOURNAMENT SCOUT | selected={res['selected_count']} | "
            f"families=[{fams}] | out={res['out_path']} ==="
        )
        return 0

    if args.subcmd == "run-grid":
        summary = run_grid(
            args.spec,
            root_dir=eff_root,
            max_workers=args.max_workers,
            headroom_gb=args.headroom_gb,
            in_memory=True if args.in_memory else None,
            skip_known_rejected=False if args.include_known_rejected else None,
            mmap_dir=args.mmap_dir,
            persist_mmap=bool(args.persist_mmap),
        )
        sem = summary["memory_semaphore"]
        cache_info = summary.get("in_memory_cache")
        cache_tag = (
            f" | cache_hits(stream={cache_info['stream_hits']},ohlcv={cache_info['ohlcv_hits']})"
            if isinstance(cache_info, dict)
            else ""
        )
        print(
            f"=== QUANT TOURNAMENT GRID | mode={summary['execution_mode']} | points={summary['succeeded_points']}/{summary['total_points']} | "
            f"avail_ram={sem['initial_available_ram_gb']}GB | safe_limit={sem['initial_safe_worker_limit']} | "
            f"peak_workers={sem['peak_concurrent_workers']}{cache_tag} | summary={summary['summary_path']} ==="
        )
        return 0 if summary["all_succeeded"] else 1

    if args.subcmd == "referee":
        report = run_referee(
            args.baseline,
            args.grid_dir,
            flows=args.flows,
            param_name=args.param_name,
            min_plateau_span=int(args.min_plateau_span),
            out_json=args.out_json,
            out_md=args.out_md,
            root_dir=eff_root,
        )
        win = report["recommended_winner"]
        if win:
            pval = win["param_value"]
            pval_txt = f"{pval:g}" if isinstance(pval, (int, float)) and not isinstance(pval, bool) else str(pval)
            win_txt = f"{win['param_name']}={pval_txt} ({win['delta_net_r']:+.2f}R)"
        else:
            win_txt = "NONE"
        print(
            f"=== QUANT TOURNAMENT REFEREE | candidates={report['total_candidates']} | "
            f"approved={report['approved_count']} | spikes_rejected={report['rejected_spike_count']} | "
            f"winner={win_txt} | md={report['out_md_path']} ==="
        )
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
