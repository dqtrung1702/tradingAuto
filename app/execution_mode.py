"""Tính `effective_mode` tập trung cho từng luồng (OFF / PAPER / LIVE / BLOCKED).

Quy tắc fail-closed: luồng YÊU CẦU Live nhưng service/MT5 chưa sẵn sàng thì là `BLOCKED` (không gửi lệnh, không âm thầm
chạy Paper). Chỉ luồng được cấu hình Paper mới chạy Paper.
"""

from __future__ import annotations

from typing import Any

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
    """Trả `{requested_mode, effective_mode, reason}`.

    - `enabled=False` -> OFF.
    - Yêu cầu Paper -> PAPER.
    - Yêu cầu Live: `live_ready` và không có `blocked_reason` -> LIVE; ngược lại -> BLOCKED kèm lý do.
    """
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
) -> dict[str, str]:
    """Thu thập `effective_mode` (OFF/PAPER/LIVE/BLOCKED) thực tế của toàn bộ luồng đang chạy."""
    flow_modes: dict[str, str] = {}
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
                sym_up = str(sym).upper()
                fid1 = (
                    "B1"
                    if "BTC" in sym_up
                    else ("J1" if "USDJPY" in sym_up else ("X1" if ("XAU" in sym_up or "GOLD" in sym_up) else "L1"))
                )
                l1_info = eng._l1_mode_info() if hasattr(eng, "_l1_mode_info") else {}
                flow_modes[f"{sym}:{fid1}"] = str(l1_info.get("effective_mode") or OFF)
            if getattr(eng, "_is_l2_profile_enabled", lambda: True)():
                fid2 = "B2" if "BTC" in str(sym).upper() else "L2"
                l2_info = eng._l2_mode_info() if hasattr(eng, "_l2_mode_info") else {}
                flow_modes[f"{sym}:{fid2}"] = str(l2_info.get("effective_mode") or OFF)
    if experimental_flows is not None and hasattr(experimental_flows, "status_all"):
        try:
            for f in experimental_flows.status_all().get("flows") or []:
                flow_modes[f"{f['symbol']}:{f['flow_id']}"] = str(f.get("effective_mode") or OFF)
        except Exception:
            pass
    return flow_modes


def summarize_flow_modes(flow_modes: dict[str, str]) -> dict[str, Any]:
    """Tổng hợp chế độ toàn hệ thống từ `effective_mode` từng luồng (không suy ra từ riêng kết nối MT5)."""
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
