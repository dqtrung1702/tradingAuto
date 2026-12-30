from __future__ import annotations

from typing import Any

from .configs import core_slot_flow_id

OFF = "OFF"
PAPER = "PAPER"
LIVE = "LIVE"
BLOCKED = "BLOCKED"

LIVE_NOT_RUNNING_REASON = (
    "Luồng yêu cầu LIVE nhưng dịch vụ Live MT5 chưa sẵn sàng "
    "(kiểm tra kết nối & đăng nhập MT5 terminal)."
)


def compute_effective_mode(
    *,
    enabled: bool,
    requested_live: bool,
    live_ready: bool,
    blocked_reason: str | None = None,
) -> dict[str, Any]:
    requested = "live" if requested_live else "paper"
    if not enabled:
        return {"requested_mode": requested, "effective_mode": OFF, "reason": None}
    if not requested_live:
        return {"requested_mode": requested, "effective_mode": PAPER, "reason": None}
    if blocked_reason:
        return {"requested_mode": requested, "effective_mode": BLOCKED, "reason": blocked_reason}
    if not live_ready:
        return {"requested_mode": requested, "effective_mode": BLOCKED, "reason": LIVE_NOT_RUNNING_REASON}
    return {"requested_mode": requested, "effective_mode": LIVE, "reason": None}


def collect_runtime_flow_modes(
    auto_engine: Any = None,
    experimental_flows: Any = None,
    boss_flow: Any = None,
) -> dict[str, str]:
    flow_modes: dict[str, str] = {}
    exp_runners = getattr(experimental_flows, "runners", None) if experimental_flows is not None else None
    exp_fids = {str(k).upper() for k in exp_runners.keys()} if isinstance(exp_runners, dict) else set()
    if auto_engine is not None:
        engines = getattr(auto_engine, "engines", None)
        if not isinstance(engines, dict):
            sym_single = getattr(auto_engine, "symbol", None)
            engines = {sym_single: auto_engine} if sym_single else {}
        for sym, eng in engines.items():
            if (
                getattr(eng, "_is_l1_profile_enabled", lambda: True)()
                and not getattr(eng, "_is_forex_l2_only_symbol", lambda: False)()
            ):
                fid1 = core_slot_flow_id(str(sym), 1)
                if fid1.upper() not in exp_fids:
                    l1_info = eng._l1_mode_info() if hasattr(eng, "_l1_mode_info") else {}
                    flow_modes[f"{sym}:{fid1}"] = str(l1_info.get("effective_mode") or OFF)
            if getattr(eng, "_is_l2_profile_enabled", lambda: True)():
                fid2 = core_slot_flow_id(str(sym), 2)
                if fid2.upper() not in exp_fids:
                    l2_info = eng._l2_mode_info() if hasattr(eng, "_l2_mode_info") else {}
                    flow_modes[f"{sym}:{fid2}"] = str(l2_info.get("effective_mode") or OFF)
    if experimental_flows is not None and hasattr(experimental_flows, "status_all"):
        try:
            for f in experimental_flows.status_all().get("flows") or []:
                flow_modes[f"{f['symbol']}:{f['flow_id']}"] = str(f.get("effective_mode") or OFF)
        except Exception:
            pass
    if boss_flow is not None:
        try:
            is_en_fn = getattr(boss_flow, "is_enabled", None)
            b_enabled = bool(is_en_fn()) if callable(is_en_fn) else bool((getattr(boss_flow, "_config", None) or {}).get("enabled", True))
            is_live_fn = getattr(boss_flow, "is_live_mode", None)
            b_live = bool(is_live_fn()) if callable(is_live_fn) else bool((getattr(boss_flow, "_config", None) or {}).get("live_mode", False))
            b_ready = False
            b_reason: str | None = None
            if b_live:
                live_exec = getattr(boss_flow, "live_executor", None)
                if live_exec is not None and hasattr(live_exec, "live_account_snapshot"):
                    snap = live_exec.live_account_snapshot()
                    b_ready = bool(getattr(live_exec, "_initialized", True) and isinstance(snap, dict) and snap.get("ok"))
                    if not b_ready:
                        b_reason = str((snap or {}).get("error") or LIVE_NOT_RUNNING_REASON)
            b_info = compute_effective_mode(
                enabled=b_enabled,
                requested_live=b_live,
                live_ready=b_ready,
                blocked_reason=b_reason,
            )
            flow_modes["BOSS"] = str(b_info["effective_mode"])
        except Exception:
            pass
    return flow_modes


def summarize_flow_modes(flow_modes: dict[str, str]) -> dict[str, Any]:
    counts: dict[str, int] = {LIVE: 0, PAPER: 0, BLOCKED: 0, OFF: 0}
    for raw_mode in flow_modes.values():
        mode = str(raw_mode).strip().upper()
        if mode in counts:
            counts[mode] += 1
    if counts[BLOCKED] > 0:
        summary_mode = "blocked"
    elif counts[LIVE] > 0 and counts[PAPER] > 0:
        summary_mode = "mixed"
    elif counts[LIVE] > 0:
        summary_mode = "live"
    elif counts[PAPER] > 0:
        summary_mode = "paper"
    else:
        summary_mode = "off"
    return {"summary_mode": summary_mode, "counts": counts}
