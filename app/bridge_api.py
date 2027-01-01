from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import hmac
import json
import math
import os
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict

from . import liquidity_context, tuning_journal
from .config import get_settings
from .execution_mode import collect_runtime_flow_modes, compute_effective_mode, summarize_flow_modes
from .ohlcv_store import ParquetOHLCVStore
from .paper_store import PaperStore
from .routine_state import discover_peer_flows_readonly
from .smc_risk import compute_open_portfolio_risk, get_risk_controls_manifest

router = APIRouter(prefix="/api/bridge", tags=["bridge"])
ROOT_DIR = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)


def _is_loopback(host: str | None) -> bool:
    if not host:
        return False
    h = host.strip().lower()
    return h in ("127.0.0.1", "::1", "localhost", "testclient")


def verify_bridge_access(request: Request) -> None:
    settings = get_settings()
    configured_key = (getattr(settings, "bridge_api_key", None) or os.getenv("BRIDGE_API_KEY") or "").strip()
    provided_key = (request.headers.get("X-Bridge-Key") or "").strip()
    client_host = request.client.host if request.client else None

    if configured_key:
        if not provided_key or not hmac.compare_digest(provided_key, configured_key):
            raise HTTPException(status_code=403, detail="Sai hoặc thiếu khóa bảo mật X-Bridge-Key.")
        return

    is_proxied = bool(
        request.headers.get("X-Forwarded-For")
        or request.headers.get("X-Forwarded-Host")
        or request.headers.get("Tailscale-Funnel-Request")
    )
    if is_proxied or not _is_loopback(client_host):
        raise HTTPException(
            status_code=403,
            detail="Kết nối Bridge từ xa yêu cầu thiết lập BRIDGE_API_KEY trên RadarTrading Core.",
        )


class LiquidityMapPushRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    schema_version: int = 1
    generated_at: str | None = None
    macro_summary: str = ""
    news_blackout_windows: list[dict[str, Any]] = []
    thin_liquidity_windows: list[dict[str, Any]] = []
    symbols: dict[str, Any] = {}


class BridgeParamUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    displacement_mult: float | None = None
    buffer_atr_mult: float | None = None
    swing_left: int | None = None
    max_penetration_atr: float | None = None
    min_wick_body_ratio: float | None = None
    eqh_tolerance_atr: float | None = None
    l2_enabled: bool | None = None
    l2_timeframe_preset: str | None = None
    l2_trigger_tf: str | None = None
    l2_setup_tf: str | None = None
    l2_macro_tf: str | None = None
    l2_buffer_atr_mult: float | None = None
    l2_swing_left: int | None = None
    l2_min_penetration_atr: float | None = None
    l2_primary_rr: float | None = None
    l2_min_opposing_rr: float | None = None
    l2_max_opposing_rr: float | None = None
    l2_min_pool_score: float | None = None
    l2_allow_counter_setup: bool | None = None
    log_cooldown: bool = True


@router.get("/status")
def bridge_status(request: Request) -> dict[str, Any]:
    verify_bridge_access(request)
    settings = get_settings()
    store: PaperStore | None = getattr(request.app.state, "paper_store", None)
    if store is None:
        store = PaperStore(Path(settings.paper_db_path))
        store.initialize()

    auto_mgr = getattr(request.app.state, "smc_auto_engine", None)
    market_data = getattr(request.app.state, "market_data", None)
    from .configs import LIVE_SYMBOLS
    active_syms = getattr(auto_mgr, "active_symbols", list(LIVE_SYMBOLS))

    symbols_info: dict[str, Any] = {}
    for sym in active_syms:
        st = store.get_auto_state(sym)
        symbols_info[sym] = {
            "enabled": bool(st.enabled),
            "trigger_tf": st.trigger_tf,
            "setup_tf": st.setup_tf,
            "macro_tf": st.macro_tf,
            "displacement_mult": st.displacement_mult,
            "buffer_atr_mult": st.buffer_atr_mult,
            "swing_left": st.swing_left,
            "max_penetration_atr": getattr(st, "max_penetration_atr", 1.0),
            "min_wick_body_ratio": getattr(st, "min_wick_body_ratio", 1.2),
            "eqh_tolerance_atr": getattr(st, "eqh_tolerance_atr", 0.12),
            "l2_enabled": bool(getattr(st, "l2_enabled", True)),
            "l2_timeframe_preset": getattr(st, "l2_timeframe_preset", st.timeframe_preset),
            "l2_trigger_tf": getattr(st, "l2_trigger_tf", st.trigger_tf),
            "l2_setup_tf": getattr(st, "l2_setup_tf", st.setup_tf),
            "l2_macro_tf": getattr(st, "l2_macro_tf", st.macro_tf),
            "l2_buffer_atr_mult": getattr(st, "l2_buffer_atr_mult", st.buffer_atr_mult),
            "l2_swing_left": getattr(st, "l2_swing_left", st.swing_left),
            "l2_min_penetration_atr": getattr(st, "l2_min_penetration_atr", 0.025),
            "l2_primary_rr": getattr(st, "l2_primary_rr", 1.6),
            "l2_min_opposing_rr": getattr(st, "l2_min_opposing_rr", 1.3),
            "l2_max_opposing_rr": getattr(st, "l2_max_opposing_rr", 2.0),
            "l2_min_pool_score": getattr(st, "l2_min_pool_score", None),
            "l2_allow_counter_setup": getattr(st, "l2_allow_counter_setup", None),
            "l1_live_mode": getattr(st, "l1_live_mode", None),
            "l2_live_mode": getattr(st, "l2_live_mode", None),
        }

    lmap = liquidity_context.load_liquidity_map()
    map_levels_total = sum(
        len(v.get("key_levels", []))
        for v in (lmap.get("symbols") or {}).values()
        if isinstance(v, dict)
    )
    open_positions = store.get_open_positions()

    live_ready = bool(getattr(request.app.state, "live_ready", False))
    live_service = getattr(request.app.state, "live_service", None)
    open_risk: dict[str, Any] | None = None
    if live_service is not None and hasattr(live_service, "status"):
        try:
            open_risk = live_service.status().get("open_risk")
        except Exception:
            open_risk = None
    if open_risk is None:
        try:
            open_risk = compute_open_portfolio_risk(open_positions)
        except Exception:
            open_risk = None
    exp_flows = getattr(request.app.state, "experimental_flows", None)
    boss_flow = getattr(request.app.state, "boss_flow", None)
    if auto_mgr is not None or exp_flows is not None or boss_flow is not None:
        flows_effective_mode = collect_runtime_flow_modes(auto_mgr, exp_flows, boss_flow=boss_flow)
    else:
        flows_effective_mode = {
            pf["flow_key"]: str(
                compute_effective_mode(
                    enabled=(pf["configured_mode"] != "OFF"),
                    requested_live=(pf["configured_mode"] == "LIVE"),
                    live_ready=live_ready,
                )["effective_mode"]
            )
            for pf in discover_peer_flows_readonly(
                root_dir=getattr(request.app.state, "root_dir", ROOT_DIR),
                live_db_path=store.db_path,
            )
        }
    mode_summary = summarize_flow_modes(flows_effective_mode)
    return {
        "app": "RadarTrading Core",
        "version": "2.0-hybrid",
        "server_time_utc": datetime.now(timezone.utc).isoformat(),
        "live_ready": live_ready,
        "trading_mode": "per_flow",
        "effective_trading_mode": mode_summary["summary_mode"],
        "flow_mode_counts": mode_summary["counts"],
        "flows_effective_mode": flows_effective_mode,
        "mt5_connected": bool(getattr(market_data, "connected", False)),
        "open_positions_count": len(open_positions),
        "open_risk": open_risk,
        "risk_controls": get_risk_controls_manifest(),
        "journal_health": tuning_journal.get_journal_health(),
        "active_symbols": symbols_info,
        "liquidity_map": {
            "generated_at": lmap.get("generated_at"),
            "total_key_levels": map_levels_total,
            "news_blackout_count": len(lmap.get("news_blackout_windows") or []),
            "thin_liquidity_count": len(lmap.get("thin_liquidity_windows") or []),
            "macro_summary": lmap.get("macro_summary", ""),
        },
    }


@router.post("/liquidity-map")
def bridge_push_liquidity_map(payload: LiquidityMapPushRequest, request: Request) -> dict[str, Any]:
    verify_bridge_access(request)
    data = payload.model_dump()
    if not data.get("generated_at"):
        data["generated_at"] = datetime.now(timezone.utc).isoformat()

    target = liquidity_context.DEFAULT_MAP_PATH
    with liquidity_context._MAP_WRITE_LOCK:
        try:
            existing = liquidity_context.load_map_or_raise(target)
        except liquidity_context.LiquidityMapReadError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        merged = liquidity_context.merge_preserving_manual_plan(existing, data)
        liquidity_context.atomic_write_json(target, merged)
        reloaded = liquidity_context.load_liquidity_map(force=True)
        try:
            from .map_plan_archive import append_map_plan_snapshot

            append_map_plan_snapshot(reloaded, source="bridge_push")
        except Exception:
            pass
    total_levels = sum(
        len(v.get("key_levels", []))
        for v in (reloaded.get("symbols") or {}).values()
        if isinstance(v, dict)
    )
    return {
        "ok": True,
        "generated_at": reloaded.get("generated_at"),
        "symbols_count": len(reloaded.get("symbols") or {}),
        "total_key_levels": total_levels,
        "news_blackout_count": len(reloaded.get("news_blackout_windows") or []),
    }


@router.post("/smc-params")
def bridge_update_smc_params(req: BridgeParamUpdateRequest, request: Request) -> dict[str, Any]:
    verify_bridge_access(request)
    settings = get_settings()
    store: PaperStore | None = getattr(request.app.state, "paper_store", None)
    if store is None:
        store = PaperStore(Path(settings.paper_db_path))
        store.initialize()

    sym = req.symbol.strip()
    if not sym:
        raise HTTPException(status_code=400, detail="Symbol không được để trống.")
    state = store.get_auto_state(sym)
    old_vals = {
        "displacement_mult": state.displacement_mult,
        "buffer_atr_mult": state.buffer_atr_mult,
        "swing_left": state.swing_left,
        "max_penetration_atr": getattr(state, "max_penetration_atr", 1.0),
        "min_wick_body_ratio": getattr(state, "min_wick_body_ratio", 1.2),
        "eqh_tolerance_atr": getattr(state, "eqh_tolerance_atr", 0.12),
        "l2_enabled": bool(getattr(state, "l2_enabled", True)),
        "l2_timeframe_preset": getattr(state, "l2_timeframe_preset", state.timeframe_preset),
        "l2_trigger_tf": getattr(state, "l2_trigger_tf", state.trigger_tf),
        "l2_setup_tf": getattr(state, "l2_setup_tf", state.setup_tf),
        "l2_macro_tf": getattr(state, "l2_macro_tf", state.macro_tf),
        "l2_buffer_atr_mult": getattr(state, "l2_buffer_atr_mult", state.buffer_atr_mult),
        "l2_swing_left": getattr(state, "l2_swing_left", state.swing_left),
        "l2_min_penetration_atr": getattr(state, "l2_min_penetration_atr", 0.025),
        "l2_primary_rr": getattr(state, "l2_primary_rr", 1.6),
        "l2_min_opposing_rr": getattr(state, "l2_min_opposing_rr", 1.3),
        "l2_max_opposing_rr": getattr(state, "l2_max_opposing_rr", 2.0),
        "l2_min_pool_score": getattr(state, "l2_min_pool_score", None),
        "l2_allow_counter_setup": getattr(state, "l2_allow_counter_setup", None),
    }

    def _valid_float(name: str, val: float, *, allow_zero: bool = False, digits: int = 2) -> float:
        if isinstance(val, bool):
            raise HTTPException(status_code=400, detail=f"Tham số {name} phải là số thực, không nhận boolean.")
        f_val = float(val)
        if not math.isfinite(f_val) or (f_val < 0.0 if allow_zero else f_val <= 0.0):
            op = ">= 0" if allow_zero else "> 0"
            raise HTTPException(status_code=400, detail=f"Tham số {name} phải hữu hạn và {op}.")
        return round(f_val, digits)

    updates: dict[str, Any] = {}
    if req.displacement_mult is not None:
        updates["displacement_mult"] = _valid_float("displacement_mult", req.displacement_mult, digits=2)
    if req.buffer_atr_mult is not None:
        updates["buffer_atr_mult"] = _valid_float("buffer_atr_mult", req.buffer_atr_mult, digits=2)
    if req.swing_left is not None:
        if isinstance(req.swing_left, bool) or int(req.swing_left) < 1:
            raise HTTPException(status_code=400, detail="Tham số swing_left phải >= 1.")
        updates["swing_left"] = int(req.swing_left)
    if req.max_penetration_atr is not None:
        updates["max_penetration_atr"] = _valid_float("max_penetration_atr", req.max_penetration_atr, digits=2)
    if req.min_wick_body_ratio is not None:
        updates["min_wick_body_ratio"] = _valid_float("min_wick_body_ratio", req.min_wick_body_ratio, digits=2)
    if req.eqh_tolerance_atr is not None:
        updates["eqh_tolerance_atr"] = _valid_float("eqh_tolerance_atr", req.eqh_tolerance_atr, digits=3)
    if req.l2_enabled is not None:
        updates["l2_enabled"] = bool(req.l2_enabled)
    if req.l2_timeframe_preset is not None:
        updates["l2_timeframe_preset"] = str(req.l2_timeframe_preset).strip()
    if req.l2_trigger_tf is not None:
        updates["l2_trigger_tf"] = str(req.l2_trigger_tf).strip()
    if req.l2_setup_tf is not None:
        updates["l2_setup_tf"] = str(req.l2_setup_tf).strip()
    if req.l2_macro_tf is not None:
        updates["l2_macro_tf"] = str(req.l2_macro_tf).strip()
    if req.l2_buffer_atr_mult is not None:
        updates["l2_buffer_atr_mult"] = _valid_float("l2_buffer_atr_mult", req.l2_buffer_atr_mult, digits=2)
    if req.l2_swing_left is not None:
        if isinstance(req.l2_swing_left, bool) or int(req.l2_swing_left) < 1:
            raise HTTPException(status_code=400, detail="Tham số l2_swing_left phải >= 1.")
        updates["l2_swing_left"] = int(req.l2_swing_left)
    if req.l2_min_penetration_atr is not None:
        updates["l2_min_penetration_atr"] = _valid_float("l2_min_penetration_atr", req.l2_min_penetration_atr, allow_zero=True, digits=4)
    if req.l2_primary_rr is not None:
        updates["l2_primary_rr"] = _valid_float("l2_primary_rr", req.l2_primary_rr, digits=2)
    if req.l2_min_opposing_rr is not None:
        updates["l2_min_opposing_rr"] = _valid_float("l2_min_opposing_rr", req.l2_min_opposing_rr, digits=2)
    if req.l2_max_opposing_rr is not None:
        updates["l2_max_opposing_rr"] = _valid_float("l2_max_opposing_rr", req.l2_max_opposing_rr, digits=2)
    if req.l2_min_pool_score is not None:
        updates["l2_min_pool_score"] = _valid_float("l2_min_pool_score", req.l2_min_pool_score, allow_zero=True, digits=2)
    if req.l2_allow_counter_setup is not None:
        updates["l2_allow_counter_setup"] = bool(req.l2_allow_counter_setup)

    eff_min_opp = updates.get("l2_min_opposing_rr", old_vals["l2_min_opposing_rr"])
    eff_max_opp = updates.get("l2_max_opposing_rr", old_vals["l2_max_opposing_rr"])
    if eff_min_opp is not None and eff_max_opp is not None and float(eff_min_opp) > float(eff_max_opp):
        raise HTTPException(status_code=400, detail="l2_min_opposing_rr không được lớn hơn l2_max_opposing_rr.")

    from .experimental_flows import TIMEFRAMES
    from .smc_auto import TIMEFRAME_PRESETS

    for tf_field in ("l2_trigger_tf", "l2_setup_tf", "l2_macro_tf"):
        if tf_field in updates and updates[tf_field] not in TIMEFRAMES:
            raise HTTPException(
                status_code=400,
                detail=f"Khung thời gian {tf_field}={updates[tf_field]!r} không hợp lệ.",
            )
    if any(k in updates for k in ("l2_trigger_tf", "l2_setup_tf", "l2_macro_tf")):
        eff_l2_trig = str(updates.get("l2_trigger_tf") or old_vals.get("l2_trigger_tf") or "")
        eff_l2_setup = str(updates.get("l2_setup_tf") or old_vals.get("l2_setup_tf") or "")
        eff_l2_macro = str(updates.get("l2_macro_tf") or old_vals.get("l2_macro_tf") or "")
        if eff_l2_trig in TIMEFRAMES and eff_l2_setup in TIMEFRAMES and eff_l2_macro in TIMEFRAMES:
            if not (TIMEFRAMES[eff_l2_trig] < TIMEFRAMES[eff_l2_setup] <= TIMEFRAMES[eff_l2_macro]):
                raise HTTPException(
                    status_code=400,
                    detail=f"Thứ tự khung thời gian L2 không hợp lệ: trigger({eff_l2_trig}) < setup({eff_l2_setup}) <= macro({eff_l2_macro}).",
                )
    if "l2_timeframe_preset" in updates and updates["l2_timeframe_preset"] not in (*TIMEFRAME_PRESETS.keys(), "custom"):
        raise HTTPException(
            status_code=400,
            detail=f"Preset khung thời gian l2_timeframe_preset={updates['l2_timeframe_preset']!r} không hợp lệ.",
        )

    touches_strategy = any(k != "l2_enabled" for k in updates)
    if touches_strategy:
        db_resolved = store.db_path.resolve()
        eff_root = getattr(request.app.state, "root_dir", None)
        if eff_root is None:
            eff_root = db_resolved.parent.parent if db_resolved.parent.name.lower() == "data" else ROOT_DIR
        try:
            from tools import agent_bus

            blocking = agent_bus.find_blocking_locks(Path(eff_root), symbol=sym)
        except Exception as lock_exc:
            raise HTTPException(
                status_code=409,
                detail=f"Không đọc được trạng thái khóa parity (fail-closed): {type(lock_exc).__name__}: {lock_exc}",
            ) from lock_exc
        if blocking:
            lock_names = ", ".join(f"{lk.get('flow')}({lk.get('reason')})" for lk in blocking)
            raise HTTPException(
                status_code=409,
                detail=f"Symbol {sym} đang bị khóa PARITY_LOCKED ({lock_names}); cần giải phóng khóa parity trước.",
            )

    if updates:
        state = replace(state, **updates)
        store.save_auto_state(state, symbol=sym)
        from .paper_api import _sync_exp_runner_for_core_slot

        l1_exp: dict[str, Any] = {}
        for k in (
            "displacement_mult",
            "buffer_atr_mult",
            "swing_left",
            "max_penetration_atr",
            "min_wick_body_ratio",
            "eqh_tolerance_atr",
        ):
            if k in updates:
                l1_exp[k] = updates[k]
        if l1_exp:
            _sync_exp_runner_for_core_slot(request, sym, 1, l1_exp)

        l2_map = {
            "l2_enabled": "enabled",
            "l2_trigger_tf": "trigger_tf",
            "l2_setup_tf": "setup_tf",
            "l2_macro_tf": "macro_tf",
            "l2_buffer_atr_mult": "buffer_atr_mult",
            "l2_swing_left": "swing_left",
            "max_penetration_atr": "max_penetration_atr",
            "min_wick_body_ratio": "min_wick_body_ratio",
            "eqh_tolerance_atr": "eqh_tolerance_atr",
            "l2_min_penetration_atr": "min_penetration_atr",
            "l2_primary_rr": "primary_rr",
            "l2_min_opposing_rr": "min_opposing_rr",
            "l2_max_opposing_rr": "max_opposing_rr",
            "l2_min_pool_score": "min_pool_score",
            "l2_allow_counter_setup": "allow_counter_setup",
        }
        l2_exp = {dst: updates[src] for src, dst in l2_map.items() if src in updates}
        if l2_exp:
            _sync_exp_runner_for_core_slot(request, sym, 2, l2_exp)

    auto_mgr = getattr(request.app.state, "smc_auto_engine", None)
    live_synced = False
    if auto_mgr is not None and hasattr(auto_mgr, "sync_from_db_if_changed"):
        try:
            auto_mgr.sync_from_db_if_changed()
            live_synced = True
        except Exception:
            live_synced = False

    new_vals = {
        "displacement_mult": state.displacement_mult,
        "buffer_atr_mult": state.buffer_atr_mult,
        "swing_left": state.swing_left,
        "max_penetration_atr": state.max_penetration_atr,
        "min_wick_body_ratio": state.min_wick_body_ratio,
        "eqh_tolerance_atr": state.eqh_tolerance_atr,
        "l2_enabled": bool(getattr(state, "l2_enabled", True)),
        "l2_timeframe_preset": getattr(state, "l2_timeframe_preset", state.timeframe_preset),
        "l2_trigger_tf": getattr(state, "l2_trigger_tf", state.trigger_tf),
        "l2_setup_tf": getattr(state, "l2_setup_tf", state.setup_tf),
        "l2_macro_tf": getattr(state, "l2_macro_tf", state.macro_tf),
        "l2_buffer_atr_mult": getattr(state, "l2_buffer_atr_mult", state.buffer_atr_mult),
        "l2_swing_left": getattr(state, "l2_swing_left", state.swing_left),
        "l2_min_penetration_atr": getattr(state, "l2_min_penetration_atr", 0.025),
        "l2_primary_rr": getattr(state, "l2_primary_rr", 1.6),
        "l2_min_opposing_rr": getattr(state, "l2_min_opposing_rr", 1.3),
        "l2_max_opposing_rr": getattr(state, "l2_max_opposing_rr", 2.0),
        "l2_min_pool_score": getattr(state, "l2_min_pool_score", None),
        "l2_allow_counter_setup": getattr(state, "l2_allow_counter_setup", None),
    }

    changed = [(k, old_vals[k], new_vals[k]) for k in new_vals if old_vals[k] != new_vals[k]]
    if changed:
        try:
            from .config_ledger import append_config_ledger_entry
            from .configs import core_slot_flow_id, get_symbol_profile

            sprof = get_symbol_profile(sym)
            l1_only_keys = {"displacement_mult", "buffer_atr_mult", "swing_left"}
            shared_keys = {"max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr"}
            l2_map_ledger = {
                "l2_enabled": "enabled",
                "l2_trigger_tf": "trigger_tf",
                "l2_setup_tf": "setup_tf",
                "l2_macro_tf": "macro_tf",
                "l2_buffer_atr_mult": "buffer_atr_mult",
                "l2_swing_left": "swing_left",
                "max_penetration_atr": "max_penetration_atr",
                "min_wick_body_ratio": "min_wick_body_ratio",
                "eqh_tolerance_atr": "eqh_tolerance_atr",
                "l2_min_penetration_atr": "min_penetration_atr",
                "l2_primary_rr": "primary_rr",
                "l2_min_opposing_rr": "min_opposing_rr",
                "l2_max_opposing_rr": "max_opposing_rr",
                "l2_min_pool_score": "min_pool_score",
                "l2_allow_counter_setup": "allow_counter_setup",
            }
            l2_trigger_keys = set(l2_map_ledger.keys()) | {"l2_timeframe_preset"}
            changed_key_names = {k for k, _, _ in changed}

            slot_entries: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
            if (changed_key_names & (l1_only_keys | shared_keys)) and (sprof is None or bool(sprof.enable_luong_1)):
                s1_keys = l1_only_keys | shared_keys
                old_s1 = {"symbol": sym, **{k: old_vals[k] for k in sorted(s1_keys)}}
                new_s1 = {"symbol": sym, **{k: new_vals[k] for k in sorted(s1_keys)}}
                slot_entries.append((core_slot_flow_id(sym, 1), old_s1, new_s1))
            if (changed_key_names & l2_trigger_keys) and (sprof is None or bool(sprof.enable_luong_2)):
                old_s2 = {"symbol": sym, **{dst: old_vals[src] for src, dst in l2_map_ledger.items()}}
                new_s2 = {"symbol": sym, **{dst: new_vals[src] for src, dst in l2_map_ledger.items()}}
                slot_entries.append((core_slot_flow_id(sym, 2), old_s2, new_s2))
            if not slot_entries:
                s1_keys = l1_only_keys | shared_keys
                slot_entries.append(
                    (
                        core_slot_flow_id(sym, 1),
                        {"symbol": sym, **{k: old_vals[k] for k in sorted(s1_keys)}},
                        {"symbol": sym, **{k: new_vals[k] for k in sorted(s1_keys)}},
                    )
                )
            seen_slot_fids: set[str] = set()
            for t_fid, o_cfg, n_cfg in slot_entries:
                if not t_fid or t_fid in seen_slot_fids:
                    continue
                seen_slot_fids.add(t_fid)
                append_config_ledger_entry(
                    flow_id=t_fid,
                    symbol=sym,
                    old_cfg=o_cfg,
                    new_cfg=n_cfg,
                    actor="radarquant_bridge",
                    api_synced=live_synced,
                    data_dir_or_db=store.db_path,
                )
        except Exception:
            pass

    if req.log_cooldown and changed:
        db_res = store.db_path.resolve()
        app_root = getattr(request.app.state, "root_dir", None)
        if db_res.parent.name.lower() == "data":
            eff_data_dir = db_res.parent
        elif app_root is not None:
            eff_data_dir = Path(app_root).resolve() / "data"
        else:
            eff_data_dir = ROOT_DIR / "data"
        changes_path = eff_data_dir / "tuning" / "param_changes.jsonl"
        changes_path.parent.mkdir(parents=True, exist_ok=True)
        now_iso = datetime.now(timezone.utc).isoformat()
        with changes_path.open("a", encoding="utf-8") as fh:
            for p_name, o_val, n_val in changed:
                fh.write(
                    json.dumps(
                        {
                            "logged_at": now_iso,
                            "symbol": sym,
                            "param": p_name,
                            "old": o_val,
                            "new": n_val,
                            "api_synced": live_synced,
                            "source": "RadarQuant_Bridge",
                        },
                        ensure_ascii=False,
                    )
                    + "\n"
                )

    return {"ok": True, "symbol": sym, "old": old_vals, "new": new_vals, "live_synced": live_synced}


@router.get("/export-ohlcv")
def bridge_export_ohlcv(
    request: Request,
    symbol: str = Query(...),
    tf: str = Query(...),
    limit: int = Query(default=2500, ge=10, le=10000),
) -> dict[str, Any]:
    verify_bridge_access(request)
    sym_clean = symbol.strip()
    tf_clean = tf.strip()
    if not sym_clean or not tf_clean:
        raise HTTPException(status_code=400, detail="Tham số symbol và tf không được để trống.")
    settings = get_settings()
    market_data = getattr(request.app.state, "market_data", None)
    feed = getattr(market_data, "feed", None) if market_data is not None else None
    app_root = getattr(request.app.state, "root_dir", None)
    eff_root = Path(app_root).resolve() if app_root is not None else ROOT_DIR

    df = None
    if feed is not None and callable(getattr(feed, "fetch_rates", None)) and getattr(market_data, "connected", False):
        try:
            df = feed.fetch_rates(sym_clean, tf_clean, count=limit)
        except Exception:
            df = None

    try:
        if df is None or df.empty:
            live_store = ParquetOHLCVStore(settings.ohlcv_dir)
            df = live_store.load_frame(tf_clean, sym_clean.upper())
        if df is None or df.empty:
            tuning_store = ParquetOHLCVStore(str(eff_root / "data" / "tuning" / "ohlcv"))
            df = tuning_store.load_frame(tf_clean, sym_clean.upper())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if df is None or df.empty:
        return {"symbol": symbol, "tf": tf, "count": 0, "bars": []}

    tail = df.tail(limit).copy()
    if "datetime" in tail.columns:
        tail["datetime"] = tail["datetime"].astype(str)
    records = tail.astype(object).where(tail.notna(), None).to_dict(orient="records")
    for rec in records:
        for key, val in rec.items():
            if isinstance(val, float) and not math.isfinite(val):
                rec[key] = None
    return {"symbol": symbol, "tf": tf, "count": len(records), "bars": records}


@router.get("/audit-data")
def bridge_audit_data(
    request: Request,
    days: int = Query(default=30, ge=1, le=180),
) -> dict[str, Any]:
    verify_bridge_access(request)
    settings = get_settings()
    store: PaperStore | None = getattr(request.app.state, "paper_store", None)
    if store is None:
        store = PaperStore(Path(settings.paper_db_path))
        store.initialize()

    cutoff_dt = datetime.now(timezone.utc) - timedelta(days=days)
    cutoff_msc = int(cutoff_dt.timestamp() * 1000)

    raw_history = [tr for tr in store.get_history(limit=10_000) if tr.closed_at_msc >= cutoff_msc]
    origins_map = store.get_position_origins_bulk([tr.position.position_id for tr in raw_history])
    trades_out = []
    for tr in raw_history:
        pos = tr.position
        origin = origins_map.get(pos.position_id, "auto_smc")
        trades_out.append({
            "position_id": pos.position_id,
            "symbol": pos.symbol,
            "side": pos.side,
            "volume": str(pos.volume),
            "entry_price": str(pos.entry_price),
            "stop_loss": str(pos.stop_loss),
            "take_profit": str(pos.take_profit),
            "opened_at_msc": pos.opened_at_msc,
            "exit_price": str(tr.exit_price),
            "closed_at_msc": tr.closed_at_msc,
            "reason": tr.reason,
            "realized_pnl": str(tr.realized_pnl),
            "origin": origin,
        })

    def _parse_logged_dt(raw: Any) -> datetime | None:
        if not raw:
            return None
        txt = str(raw).strip()
        if not txt:
            return None
        if txt.endswith("Z"):
            txt = txt[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(txt)
        except ValueError:
            return None
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)

    def _tail_jsonl(path: Path) -> list[dict[str, Any]]:
        if not path.exists():
            return []
        items: list[dict[str, Any]] = []
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            for ln in fh:
                ln = ln.strip()
                if not ln:
                    continue
                try:
                    obj = json.loads(ln)
                    if not isinstance(obj, dict):
                        continue
                    dt = _parse_logged_dt(obj.get("logged_at"))
                    if dt is not None and dt >= cutoff_dt:
                        items.append(obj)
                except Exception:
                    continue
        return items

    db_res = store.db_path.resolve()
    app_root = getattr(request.app.state, "root_dir", None)
    if db_res.parent.name.lower() == "data":
        eff_data_dir = db_res.parent
    elif app_root is not None:
        eff_data_dir = Path(app_root).resolve() / "data"
    else:
        eff_data_dir = ROOT_DIR / "data"

    return {
        "days": days,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "closed_trades": trades_out,
        "live_journal": _tail_jsonl(eff_data_dir / "tuning" / "live_journal.jsonl"),
        "param_changes": _tail_jsonl(eff_data_dir / "tuning" / "param_changes.jsonl"),
    }
