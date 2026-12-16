#!/usr/bin/env python3
"""Script cập nhật bộ tham số SMC (Timeframes, Displacement, SL Buffer, Swing Left) cho bot giao dịch."""

import argparse
import json
import logging
import sys
import urllib.error
import urllib.request
from dataclasses import asdict, replace
from datetime import datetime, timezone
from pathlib import Path

# Thêm thư mục gốc vào PYTHONPATH
BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))

from app.config import get_settings
from app.paper_store import PaperStore

logger = logging.getLogger("update_smc_params")


def _state_snapshot(state: object) -> dict:
    return {
        "trigger_tf": getattr(state, "trigger_tf", "3min"),
        "setup_tf": getattr(state, "setup_tf", "9min"),
        "macro_tf": getattr(state, "macro_tf", "1h"),
        "displacement_mult": getattr(state, "displacement_mult", 0.5),
        "buffer_atr_mult": getattr(state, "buffer_atr_mult", 0.8),
        "swing_left": getattr(state, "swing_left", 2),
        "max_penetration_atr": getattr(state, "max_penetration_atr", 1.0),
        "min_wick_body_ratio": getattr(state, "min_wick_body_ratio", 1.2),
        "eqh_tolerance_atr": getattr(state, "eqh_tolerance_atr", 0.12),
        "l2_enabled": bool(getattr(state, "l2_enabled", True)),
        "l2_timeframe_preset": getattr(state, "l2_timeframe_preset", getattr(state, "timeframe_preset", "3m_9m_1h")),
        "l2_trigger_tf": getattr(state, "l2_trigger_tf", getattr(state, "trigger_tf", "3min")),
        "l2_setup_tf": getattr(state, "l2_setup_tf", getattr(state, "setup_tf", "9min")),
        "l2_macro_tf": getattr(state, "l2_macro_tf", getattr(state, "macro_tf", "1h")),
        "l2_buffer_atr_mult": getattr(state, "l2_buffer_atr_mult", getattr(state, "buffer_atr_mult", 0.8)),
        "l2_swing_left": getattr(state, "l2_swing_left", getattr(state, "swing_left", 2)),
        "l2_min_penetration_atr": getattr(state, "l2_min_penetration_atr", 0.025),
        "l2_primary_rr": getattr(state, "l2_primary_rr", 1.6),
        "l2_min_opposing_rr": getattr(state, "l2_min_opposing_rr", 1.3),
        "l2_max_opposing_rr": getattr(state, "l2_max_opposing_rr", 2.0),
        "l2_min_pool_score": getattr(state, "l2_min_pool_score", None),
        "l2_allow_counter_setup": getattr(state, "l2_allow_counter_setup", None),
    }


def update_params(
    symbol: str,
    trigger_tf: str | None = None,
    setup_tf: str | None = None,
    macro_tf: str | None = None,
    displacement_mult: float | None = None,
    buffer_atr_mult: float | None = None,
    swing_left: int | None = None,
    max_penetration_atr: float | None = None,
    min_wick_body_ratio: float | None = None,
    eqh_tolerance_atr: float | None = None,
    l2_enabled: bool | None = None,
    l2_timeframe_preset: str | None = None,
    l2_trigger_tf: str | None = None,
    l2_setup_tf: str | None = None,
    l2_macro_tf: str | None = None,
    l2_buffer_atr_mult: float | None = None,
    l2_swing_left: int | None = None,
    l2_min_penetration_atr: float | None = None,
    l2_primary_rr: float | None = None,
    l2_min_opposing_rr: float | None = None,
    l2_max_opposing_rr: float | None = None,
    l2_min_pool_score: float | None = None,
    l2_allow_counter_setup: bool | None = None,
    db_path: Path | None = None,
    api_url: str = "http://127.0.0.1:8000",
    log_cooldown: bool = True,
) -> dict:
    settings = get_settings()
    store = PaperStore(db_path or Path(settings.paper_db_path))
    store.initialize()

    state = store.get_auto_state(symbol)
    old_state = _state_snapshot(state)

    updates = {}
    if trigger_tf:
        updates["trigger_tf"] = str(trigger_tf).strip()
    if setup_tf:
        updates["setup_tf"] = str(setup_tf).strip()
    if macro_tf:
        updates["macro_tf"] = str(macro_tf).strip()
    if displacement_mult is not None:
        updates["displacement_mult"] = round(float(displacement_mult), 2)
    if buffer_atr_mult is not None:
        updates["buffer_atr_mult"] = round(float(buffer_atr_mult), 2)
    if swing_left is not None:
        updates["swing_left"] = int(swing_left)
    if max_penetration_atr is not None:
        updates["max_penetration_atr"] = round(float(max_penetration_atr), 2)
    if min_wick_body_ratio is not None:
        updates["min_wick_body_ratio"] = round(float(min_wick_body_ratio), 2)
    if eqh_tolerance_atr is not None:
        updates["eqh_tolerance_atr"] = round(float(eqh_tolerance_atr), 3)
    if l2_enabled is not None:
        updates["l2_enabled"] = bool(l2_enabled)
    if l2_timeframe_preset:
        updates["l2_timeframe_preset"] = str(l2_timeframe_preset).strip()
    if l2_trigger_tf:
        updates["l2_trigger_tf"] = str(l2_trigger_tf).strip()
    if l2_setup_tf:
        updates["l2_setup_tf"] = str(l2_setup_tf).strip()
    if l2_macro_tf:
        updates["l2_macro_tf"] = str(l2_macro_tf).strip()
    if l2_buffer_atr_mult is not None:
        updates["l2_buffer_atr_mult"] = round(float(l2_buffer_atr_mult), 2)
    if l2_swing_left is not None:
        updates["l2_swing_left"] = int(l2_swing_left)
    if l2_min_penetration_atr is not None:
        updates["l2_min_penetration_atr"] = round(float(l2_min_penetration_atr), 4)
    if l2_primary_rr is not None:
        updates["l2_primary_rr"] = round(float(l2_primary_rr), 2)
    if l2_min_opposing_rr is not None:
        updates["l2_min_opposing_rr"] = round(float(l2_min_opposing_rr), 2)
    if l2_max_opposing_rr is not None:
        updates["l2_max_opposing_rr"] = round(float(l2_max_opposing_rr), 2)
    if l2_min_pool_score is not None:
        updates["l2_min_pool_score"] = round(float(l2_min_pool_score), 2)
    if l2_allow_counter_setup is not None:
        updates["l2_allow_counter_setup"] = bool(l2_allow_counter_setup)

    if updates:
        from app.smc_auto import TIMEFRAME_PRESETS
        next_trig = updates.get("trigger_tf", state.trigger_tf)
        next_setup = updates.get("setup_tf", state.setup_tf)
        next_macro = updates.get("macro_tf", state.macro_tf)
        tf_changed = (
            next_trig != state.trigger_tf
            or next_setup != state.setup_tf
            or next_macro != state.macro_tf
        )
        matched_preset = "custom"
        for p_name, p_cfg in TIMEFRAME_PRESETS.items():
            if (
                p_name != "custom"
                and p_cfg["trigger"] == next_trig
                and p_cfg["setup"] == next_setup
                and p_cfg["macro"] == next_macro
            ):
                matched_preset = p_name
                break
        if tf_changed or getattr(state, "timeframe_preset", "custom") != matched_preset:
            updates["timeframe_preset"] = matched_preset
        if tf_changed:
            updates["setup_json"] = None

        cur_l2_trig = getattr(state, "l2_trigger_tf", state.trigger_tf)
        cur_l2_setup = getattr(state, "l2_setup_tf", state.setup_tf)
        cur_l2_macro = getattr(state, "l2_macro_tf", state.macro_tf)
        next_l2_trig = updates.get("l2_trigger_tf", cur_l2_trig)
        next_l2_setup = updates.get("l2_setup_tf", cur_l2_setup)
        next_l2_macro = updates.get("l2_macro_tf", cur_l2_macro)
        if (
            next_l2_trig != cur_l2_trig
            or next_l2_setup != cur_l2_setup
            or next_l2_macro != cur_l2_macro
        ) and "l2_timeframe_preset" not in updates:
            matched_l2_preset = "custom"
            for p_name, p_cfg in TIMEFRAME_PRESETS.items():
                if (
                    p_name != "custom"
                    and p_cfg["trigger"] == next_l2_trig
                    and p_cfg["setup"] == next_l2_setup
                    and p_cfg["macro"] == next_l2_macro
                ):
                    matched_l2_preset = p_name
                    break
            updates["l2_timeframe_preset"] = matched_l2_preset
        state = replace(state, **updates)

    # 1. Lưu trực tiếp vào Database SQLite
    store.save_auto_state(state, symbol=symbol)

    new_state = _state_snapshot(state)

    # 2. Đồng bộ qua HTTP API nếu server FastAPI đang chạy live
    api_synced = False
    api_message = ""
    try:
        l1_keys = {"trigger_tf", "setup_tf", "macro_tf", "displacement_mult", "buffer_atr_mult", "swing_left"}
        l2_keys = {
            "l2_enabled", "l2_timeframe_preset", "l2_trigger_tf", "l2_setup_tf", "l2_macro_tf",
            "l2_buffer_atr_mult", "l2_swing_left", "max_penetration_atr", "min_wick_body_ratio",
            "eqh_tolerance_atr", "l2_min_penetration_atr", "l2_primary_rr", "l2_min_opposing_rr",
            "l2_max_opposing_rr", "l2_min_pool_score", "l2_allow_counter_setup",
        }
        has_l1_update = any(k in updates for k in l1_keys)
        has_l2_update = any(k in updates for k in l2_keys)
        if has_l1_update or not has_l2_update:
            req_data = {
                "symbol": symbol,
                "trigger_tf": new_state["trigger_tf"],
                "setup_tf": new_state["setup_tf"],
                "macro_tf": new_state["macro_tf"],
                "displacement_mult": new_state["displacement_mult"],
                "buffer_atr_mult": new_state["buffer_atr_mult"],
                "swing_left": new_state["swing_left"],
            }
            url = f"{api_url.rstrip('/')}/api/paper/auto/timeframes"
            req = urllib.request.Request(
                url,
                data=json.dumps(req_data).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3) as resp:
                if resp.status in (200, 201):
                    api_synced = True
                    api_message = "Đã đồng bộ L1 vào Live Engine."
        if has_l2_update:
            l2_req_data = {
                "symbol": symbol,
                **{k: new_state[k] for k in l2_keys if new_state[k] is not None},
            }
            l2_url = f"{api_url.rstrip('/')}/api/paper/auto/l2-config"
            l2_req = urllib.request.Request(
                l2_url,
                data=json.dumps(l2_req_data).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(l2_req, timeout=3) as resp:
                if resp.status in (200, 201):
                    api_synced = True
                    api_message = (api_message + " Đã đồng bộ L2 vào Live Engine.").strip()
    except urllib.error.HTTPError as he:
        try:
            err_body = json.loads(he.read().decode("utf-8"))
            detail = err_body.get("detail", str(he))
        except Exception:
            detail = str(he)
        api_synced = False
        api_message = f"Live Engine báo bận/từ chối ({detail}). Đã lưu vào DB để áp dụng khi đóng vị thế hoặc restart."
    except Exception as e:
        api_synced = False
        api_message = "Không kết nối được server Live (đã lưu vào DB, sẽ tự nhận khi khởi động app)."

    # 3. Ghi lịch sử thay đổi tham số vào data/tuning/param_changes.jsonl (phục vụ kiểm tra cooldown 3 ngày)
    if log_cooldown:
        try:
            changes_path = BASE_DIR / "data" / "tuning" / "param_changes.jsonl"
            changed_items = [
                (k, old_state.get(k), new_state.get(k))
                for k in new_state
                if old_state.get(k) != new_state.get(k)
            ]
            if changed_items:
                changes_path.parent.mkdir(parents=True, exist_ok=True)
                now_iso = datetime.now(timezone.utc).isoformat()
                with changes_path.open("a", encoding="utf-8") as fh:
                    for param_name, old_val, new_val in changed_items:
                        fh.write(
                            json.dumps(
                                {
                                    "logged_at": now_iso,
                                    "symbol": symbol,
                                    "param": param_name,
                                    "old": old_val,
                                    "new": new_val,
                                    "api_synced": api_synced,
                                },
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
        except Exception:
            pass
        if db_path is None:
            try:
                from app.routine_state import update_routine_context_state

                update_routine_context_state(
                    updated_by="update_smc_params",
                    extra_tuning={
                        "last_param_update": {
                            "symbol": symbol,
                            "api_synced": api_synced,
                            "logged_at_utc": datetime.now(timezone.utc).isoformat(),
                        }
                    },
                )
            except Exception:
                pass

    return {
        "symbol": symbol,
        "old": old_state,
        "new": new_state,
        "api_synced": api_synced,
        "api_message": api_message,
    }


def update_specialized_flow_params(
    flow_id: str,
    symbol: str | None = None,
    trigger_tf: str | None = None,
    setup_tf: str | None = None,
    macro_tf: str | None = None,
    displacement_mult: float | None = None,
    buffer_atr_mult: float | None = None,
    swing_left: int | None = None,
    max_penetration_atr: float | None = None,
    min_wick_body_ratio: float | None = None,
    eqh_tolerance_atr: float | None = None,
    config_path: Path | None = None,
    db_path: Path | None = None,
    changes_path: Path | None = None,
    api_url: str = "http://127.0.0.1:8000",
    log_cooldown: bool = True,
) -> dict:
    """Cập nhật tham số cho 1 trong 12 luồng chuyên biệt (`L4..L10`, `B3, B4, B6, B7`, `T1`, `U1`), lưu SQLite SSOT (hoặc JSON test) & đồng bộ Live API."""
    from app.experimental_flows import (
        BTC_FLOW_IDS,
        BTC_FLOWS_CONFIG_PATH,
        DEFAULT_BTC_FLOWS,
        DEFAULT_EXPERIMENTAL_FLOWS,
        DEFAULT_XAU_FLOWS,
        EXPERIMENTAL_CONFIG_PATH,
        XAU_FLOW_IDS,
        ExperimentalFlowConfig,
        _load_legacy_json_flow_overrides,
    )
    from app.paper_store import PaperStore

    fid = flow_id.strip().upper()
    base_map = {c.flow_id.upper(): c for c in DEFAULT_EXPERIMENTAL_FLOWS}
    if fid not in base_map:
        raise ValueError(f"Không nhận diện được mã luồng chuyên biệt {flow_id!r} (hỗ trợ: {sorted(base_map)}).")

    use_db = config_path is None
    target_db = Path(db_path) if db_path is not None else (BASE_DIR / "data" / "paper_trading.sqlite3")
    raw_file: dict = {}
    if use_db:
        cfg_store = PaperStore(target_db)
        cfg_store.initialize()
        raw_file = {**_load_legacy_json_flow_overrides(BASE_DIR), **cfg_store.get_experimental_flow_configs()}
        target_label = f"SQLite ({target_db.name}:experimental_flow_configs)"
    else:
        cfg_store = None
        target_json = Path(config_path)
        group_defaults = DEFAULT_EXPERIMENTAL_FLOWS
        if target_json.exists():
            loaded = json.loads(target_json.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                raw_file = {str(k).upper(): v for k, v in loaded.items() if isinstance(v, dict)}
        target_label = target_json.name

    base_d = asdict(base_map[fid])
    ov_d = raw_file.get(fid, {})
    cur_cfg = ExperimentalFlowConfig(**{**base_d, **{k: v for k, v in ov_d.items() if k in base_d}})
    if symbol and symbol.strip().casefold() != cur_cfg.symbol.strip().casefold():
        raise ValueError(
            f"Luồng {fid} thuộc về mã {cur_cfg.symbol}, không khớp --symbol {symbol!r}."
        )

    old_state = asdict(cur_cfg)
    updates: dict = {}
    if trigger_tf:
        updates["trigger_tf"] = str(trigger_tf).strip()
    if setup_tf:
        updates["setup_tf"] = str(setup_tf).strip()
    if macro_tf:
        updates["macro_tf"] = str(macro_tf).strip()
    if displacement_mult is not None:
        updates["displacement_mult"] = round(float(displacement_mult), 2)
    if buffer_atr_mult is not None:
        updates["buffer_atr_mult"] = round(float(buffer_atr_mult), 2)
    if swing_left is not None:
        updates["swing_left"] = max(1, int(swing_left))
    if max_penetration_atr is not None:
        updates["max_penetration_atr"] = round(float(max_penetration_atr), 2)
    if min_wick_body_ratio is not None:
        updates["min_wick_body_ratio"] = round(float(min_wick_body_ratio), 2)
    if eqh_tolerance_atr is not None:
        updates["eqh_tolerance_atr"] = round(float(eqh_tolerance_atr), 3)

    new_cfg = replace(cur_cfg, **updates) if updates else cur_cfg
    new_state = asdict(new_cfg)

    # 1. Lưu cấu hình nguyên tử vào SQLite SSOT (hoặc file JSON khi chạy test truyền config_path)
    out_group = DEFAULT_EXPERIMENTAL_FLOWS if use_db else group_defaults
    out_payload: dict = {}
    for g_base in out_group:
        gk = g_base.flow_id.upper()
        if gk == fid:
            out_payload[gk] = new_state
        elif gk in raw_file:
            gb_d = asdict(g_base)
            out_payload[gk] = {**gb_d, **{k: v for k, v in raw_file[gk].items() if k in gb_d}}
        else:
            out_payload[gk] = asdict(g_base)
    for extra_k, extra_v in raw_file.items():
        if extra_k not in out_payload:
            out_payload[extra_k] = extra_v

    if use_db and cfg_store is not None:
        cfg_store.save_all_experimental_flow_configs(out_payload)
    else:
        target_json.parent.mkdir(parents=True, exist_ok=True)
        tmp_json = target_json.with_suffix(target_json.suffix + ".tmp")
        tmp_json.write_text(json.dumps(out_payload, indent=2, ensure_ascii=False), encoding="utf-8")
        tmp_json.replace(target_json)

    # 2. Đồng bộ trực tiếp qua HTTP API nếu server FastAPI đang chạy
    api_synced = False
    api_message = ""
    if updates:
        try:
            url = f"{api_url.rstrip('/')}/api/paper/experimental-flows/{fid}/config"
            req = urllib.request.Request(
                url,
                data=json.dumps(updates).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3) as resp:
                if resp.status in (200, 201):
                    api_synced = True
                    api_message = f"Đã đồng bộ luồng {fid} vào Live Engine."
        except urllib.error.HTTPError as he:
            try:
                err_body = json.loads(he.read().decode("utf-8"))
                detail = err_body.get("detail", str(he))
            except Exception:
                detail = str(he)
            api_synced = False
            api_message = f"Live Engine báo bận/từ chối ({detail}). Đã lưu vào {target_label} (tự động hot-reload)."
        except Exception:
            api_synced = False
            api_message = f"Không kết nối được server Live (đã lưu vào {target_label}, tự động hot-reload)."
    else:
        api_message = "Không có tham số nào thay đổi."

    # 3. Ghi lịch sử cooldown vào data/tuning/param_changes.jsonl (kèm nhãn `flow`)
    if log_cooldown:
        try:
            c_path = Path(changes_path) if changes_path is not None else (BASE_DIR / "data" / "tuning" / "param_changes.jsonl")
            changed_items = [
                (k, old_state.get(k), new_state.get(k))
                for k in updates
                if old_state.get(k) != new_state.get(k)
            ]
            if changed_items:
                c_path.parent.mkdir(parents=True, exist_ok=True)
                now_iso = datetime.now(timezone.utc).isoformat()
                with c_path.open("a", encoding="utf-8") as fh:
                    for param_name, old_val, new_val in changed_items:
                        fh.write(
                            json.dumps(
                                {
                                    "logged_at": now_iso,
                                    "symbol": new_cfg.symbol,
                                    "flow": fid,
                                    "param": param_name,
                                    "old": old_val,
                                    "new": new_val,
                                    "api_synced": api_synced,
                                },
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
        except Exception:
            pass
        if config_path is None and db_path is None and changes_path is None:
            try:
                from app.routine_state import update_routine_context_state

                update_routine_context_state(
                    updated_by="update_smc_params",
                    extra_tuning={
                        "last_param_update": {
                            "symbol": new_cfg.symbol,
                            "flow": fid,
                            "api_synced": api_synced,
                            "logged_at_utc": datetime.now(timezone.utc).isoformat(),
                        }
                    },
                )
            except Exception:
                pass

    return {
        "symbol": new_cfg.symbol,
        "flow": fid,
        "config_file": str(target_db) if use_db else str(target_json),
        "old": old_state,
        "new": new_state,
        "api_synced": api_synced,
        "api_message": api_message,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Cập nhật tham số SMC cho bot giao dịch RadarTrading (toàn bộ 24 luồng).")
    parser.add_argument("--symbol", type=str, default=None, help="Symbol cần cập nhật (bắt buộc cho luồng lõi; tùy chọn khi có --flow).")
    parser.add_argument("--flow", type=str, default=None, help="Mã luồng chuyên biệt cần cập nhật (X2..X4, X6..X8, B2..B7, G2, E2, E3, T1, O1, O2).")
    parser.add_argument("--trigger-tf", type=str, default=None, help="Trigger timeframe (ví dụ: 2min, 3min, 5min).")
    parser.add_argument("--setup-tf", type=str, default=None, help="Setup timeframe (ví dụ: 6min, 9min, 15min).")
    parser.add_argument("--macro-tf", type=str, default=None, help="Macro timeframe (ví dụ: 45min, 1h, 2h).")
    parser.add_argument("--displacement", type=float, default=None, help="Displacement ATR multiplier (ví dụ: 0.65, 0.75).")
    parser.add_argument("--sl-buffer", type=float, default=None, help="Buffer ATR multiplier cho Stop Loss (ví dụ: 0.8, 0.85).")
    parser.add_argument("--swing-left", type=int, default=None, help="Số nến swing bên trái (ví dụ: 2, 3).")
    parser.add_argument("--max-penetration", type=float, default=None, help="Max Penetration ATR multiplier cho Luồng 2 (ví dụ: 0.85, 1.0).")
    parser.add_argument("--min-wick-ratio", type=float, default=None, help="Min Wick/Body Ratio cho Luồng 2 (ví dụ: 1.1, 1.2).")
    parser.add_argument("--eqh-tolerance", type=float, default=None, help="EQH Tolerance ATR cho Luồng 2 (ví dụ: 0.10, 0.12).")
    parser.add_argument("--l2-enabled", type=str, default=None, help="Bật/tắt Luồng 2 riêng cho mã (true/false).")
    parser.add_argument("--l2-preset", type=str, default=None, help="Preset khung thời gian độc lập cho Luồng 2.")
    parser.add_argument("--l2-trigger-tf", type=str, default=None, help="Trigger TF độc lập cho Luồng 2.")
    parser.add_argument("--l2-setup-tf", type=str, default=None, help="Setup TF độc lập cho Luồng 2.")
    parser.add_argument("--l2-macro-tf", type=str, default=None, help="Macro TF độc lập cho Luồng 2.")
    parser.add_argument("--l2-sl-buffer", type=float, default=None, help="Buffer ATR multiplier cho SL Luồng 2.")
    parser.add_argument("--l2-swing-left", type=int, default=None, help="Swing Left độc lập cho Luồng 2.")
    parser.add_argument("--l2-min-penetration", type=float, default=None, help="Min Sweep Penetration ATR cho Luồng 2.")
    parser.add_argument("--l2-primary-rr", type=float, default=None, help="Primary R:R mặc định cho Luồng 2.")
    parser.add_argument("--l2-min-opposing-rr", type=float, default=None, help="Min Opposing Pool R:R cho Luồng 2.")
    parser.add_argument("--l2-max-opposing-rr", type=float, default=None, help="Max Opposing Pool R:R cho Luồng 2.")
    parser.add_argument("--l2-min-pool-score", type=float, default=None, help="Ngưỡng điểm Pool tối thiểu riêng cho Luồng 2.")
    parser.add_argument("--l2-allow-counter-setup", type=str, default=None, help="Cho phép L2 đánh ngược Setup (true/false).")
    parser.add_argument("--no-log-cooldown", action="store_true", help="Không ghi vào param_changes.jsonl (dùng khi chuyển đổi profile hệ thống).")
    args = parser.parse_args()

    def _parse_bool(val: str | None) -> bool | None:
        if val is None:
            return None
        s = val.strip().lower()
        if s in ("1", "true", "yes", "on"):
            return True
        if s in ("0", "false", "no", "off"):
            return False
        raise ValueError(f"Giá trị boolean không hợp lệ: {val!r}")

    if args.flow:
        result = update_specialized_flow_params(
            flow_id=args.flow,
            symbol=args.symbol,
            trigger_tf=args.trigger_tf,
            setup_tf=args.setup_tf,
            macro_tf=args.macro_tf,
            displacement_mult=args.displacement,
            buffer_atr_mult=args.sl_buffer,
            swing_left=args.swing_left,
            max_penetration_atr=args.max_penetration,
            min_wick_body_ratio=args.min_wick_ratio,
            eqh_tolerance_atr=args.eqh_tolerance,
            log_cooldown=not args.no_log_cooldown,
        )
        sym = result["symbol"]
        fid = result["flow"]
        old_s = result["old"]
        new_s = result["new"]
        print("=" * 60)
        print(f"[✓] ĐÃ CẬP NHẬT THAM SỐ LUỒNG CHUYÊN BIỆT {sym} [{fid}]:")
        print(f"  • Timeframes        : {old_s['trigger_tf']}/{old_s['setup_tf']}/{old_s['macro_tf']} ➔ {new_s['trigger_tf']}/{new_s['setup_tf']}/{new_s['macro_tf']}")
        print(f"  • Displacement      : {old_s['displacement_mult']}x ➔ {new_s['displacement_mult']}x")
        print(f"  • SL Buffer         : {old_s['buffer_atr_mult']}x ➔ {new_s['buffer_atr_mult']}x")
        print(f"  • Swing Left        : {old_s['swing_left']} ➔ {new_s['swing_left']}")
        print(f"  • Max Pen ATR       : {old_s['max_penetration_atr']}x ➔ {new_s['max_penetration_atr']}x")
        print(f"  • Min Wick Ratio    : {old_s['min_wick_body_ratio']}x ➔ {new_s['min_wick_body_ratio']}x")
        print(f"  • EQH Tol ATR       : {old_s['eqh_tolerance_atr']}x ➔ {new_s['eqh_tolerance_atr']}x")
        print(f"  • JSON Config       : Đã lưu thành công vào {result['config_file']}")
        print(f"  • Live Engine       : {result.get('api_message', 'OK')}")
        print("=" * 60)
        return 0

    if not args.symbol:
        parser.error("Cần truyền --symbol (hoặc truyền --flow cho luồng chuyên biệt).")

    result = update_params(
        symbol=args.symbol,
        trigger_tf=args.trigger_tf,
        setup_tf=args.setup_tf,
        macro_tf=args.macro_tf,
        displacement_mult=args.displacement,
        buffer_atr_mult=args.sl_buffer,
        swing_left=args.swing_left,
        max_penetration_atr=args.max_penetration,
        min_wick_body_ratio=args.min_wick_ratio,
        eqh_tolerance_atr=args.eqh_tolerance,
        l2_enabled=_parse_bool(args.l2_enabled),
        l2_timeframe_preset=args.l2_preset,
        l2_trigger_tf=args.l2_trigger_tf,
        l2_setup_tf=args.l2_setup_tf,
        l2_macro_tf=args.l2_macro_tf,
        l2_buffer_atr_mult=args.l2_sl_buffer,
        l2_swing_left=args.l2_swing_left,
        l2_min_penetration_atr=args.l2_min_penetration,
        l2_primary_rr=args.l2_primary_rr,
        l2_min_opposing_rr=args.l2_min_opposing_rr,
        l2_max_opposing_rr=args.l2_max_opposing_rr,
        l2_min_pool_score=args.l2_min_pool_score,
        l2_allow_counter_setup=_parse_bool(args.l2_allow_counter_setup),
        log_cooldown=not args.no_log_cooldown,
    )

    sym = result["symbol"]
    old_s = result["old"]
    new_s = result["new"]

    print("=" * 60)
    print(f"[✓] ĐÃ CẬP NHẬT THAM SỐ SMC CHO {sym}:")
    print(f"  • Trigger TF        : {old_s['trigger_tf']} ➔ {new_s['trigger_tf']}")
    print(f"  • Setup TF          : {old_s['setup_tf']} ➔ {new_s['setup_tf']}")
    print(f"  • Macro TF          : {old_s['macro_tf']} ➔ {new_s['macro_tf']}")
    print(f"  • Displacement (L1) : {old_s['displacement_mult']}x ➔ {new_s['displacement_mult']}x")
    print(f"  • SL Buffer         : {old_s['buffer_atr_mult']}x ➔ {new_s['buffer_atr_mult']}x")
    print(f"  • Swing Left        : {old_s['swing_left']} ➔ {new_s['swing_left']}")
    print(f"  • Max Pen ATR (L2)  : {old_s.get('max_penetration_atr', 1.0)}x ➔ {new_s['max_penetration_atr']}x")
    print(f"  • Min Wick Ratio(L2): {old_s.get('min_wick_body_ratio', 1.2)}x ➔ {new_s['min_wick_body_ratio']}x")
    print(f"  • EQH Tol ATR (L2)  : {old_s.get('eqh_tolerance_atr', 0.12)}x ➔ {new_s['eqh_tolerance_atr']}x")
    print(f"  • SQLite DB         : Đã lưu thành công vào data/paper_trading.sqlite3")
    print(f"  • Live Engine       : {result.get('api_message', 'OK')}")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
