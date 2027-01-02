import argparse
import json
import logging
import math
import os
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import asdict, replace
from datetime import datetime, timezone
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))

from app.config import get_settings
from app.paper_store import PaperStore

logger = logging.getLogger("update_smc_params")
DEFAULT_SEED_PATH = BASE_DIR / "configs" / "flows_seed.json"


class OpenPositionLockError(RuntimeError):
    pass


def _infer_ops_root(
    root_dir: Path | None = None,
    *,
    db_path: Path | None = None,
    config_path: Path | None = None,
    seed_path: Path | None = None,
) -> Path:
    if root_dir is not None:
        return Path(root_dir).resolve()
    if db_path is not None:
        p = Path(db_path).resolve()
        return p.parent.parent if p.parent.name == "data" else p.parent
    if config_path is not None:
        p = Path(config_path).resolve()
        return p.parent.parent if p.parent.name == "configs" else p.parent
    if seed_path is not None:
        p = Path(seed_path).resolve()
        return p.parent.parent if p.parent.name == "configs" else p.parent
    return BASE_DIR


def _verify_sqlite_ro_healthy(db_file: Path) -> None:
    if not db_file.exists():
        return
    if not db_file.is_file():
        raise OpenPositionLockError(
            f"Open-Position Lock (fail-closed): đường dẫn DB {db_file} không phải file hợp lệ."
        )
    conn: sqlite3.Connection | None = None
    try:
        uri = f"file:{db_file.resolve().as_posix()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=3.0)
        conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    except (sqlite3.Error, OSError) as exc:
        raise OpenPositionLockError(
            f"Open-Position Lock (fail-closed): không đọc được DB {db_file.name} ({type(exc).__name__}: {exc})."
        ) from exc
    finally:
        if conn is not None:
            conn.close()


def _resolve_core_slot_target_flows(
    symbol: str,
    *,
    has_l1: bool = True,
    has_l2: bool = True,
) -> list[str]:
    from app.configs import core_slot_flow_id, get_symbol_profile, is_forex_l2_only_symbol

    sprof = get_symbol_profile(symbol)
    targets: list[str] = []
    l1_on = bool(sprof.enable_luong_1) if sprof is not None else (not is_forex_l2_only_symbol(symbol))
    l2_on = bool(sprof.enable_luong_2) if sprof is not None else True
    if has_l1 and l1_on and not is_forex_l2_only_symbol(symbol):
        fid1 = core_slot_flow_id(symbol, 1).upper()
        if fid1 and fid1 not in ("L1", "L2") and fid1 not in targets:
            targets.append(fid1)
    if has_l2 and l2_on:
        fid2 = core_slot_flow_id(symbol, 2).upper()
        if fid2 and fid2 not in ("L1", "L2") and fid2 not in targets:
            targets.append(fid2)
    return targets


def _enforce_open_position_lock(
    flow_ids: list[str],
    *,
    eff_root: Path,
    explicit_db: Path | None = None,
) -> None:
    if not flow_ids:
        return
    try:
        from tools.radartrading_ops import roster_ssot

        main_db = (eff_root / "data" / "paper_trading.sqlite3").resolve()
        _verify_sqlite_ro_healthy(main_db)
        if explicit_db is not None:
            _verify_sqlite_ro_healthy(Path(explicit_db).resolve())
        catalog = roster_ssot.get_flow_catalog_descriptors(eff_root)
        for fid_raw in flow_ids:
            fid = str(fid_raw or "").strip().upper()
            if not fid or fid not in catalog:
                continue
            desc = catalog[fid]
            for iso_cand in roster_ssot._resolve_isolated_db_candidates(eff_root, desc):
                _verify_sqlite_ro_healthy(iso_cand)
            open_pos = list(roster_ssot.check_open_positions_for_flow(fid, root_dir=eff_root, catalog=catalog))
            if explicit_db is not None:
                exp_resolved = Path(explicit_db).resolve()
                if exp_resolved != main_db and exp_resolved.exists():
                    extra_pos = roster_ssot._read_open_positions_from_db(
                        exp_resolved,
                        eff_root,
                        is_shared_db=True,
                        flow_id=fid,
                        flow_symbol=desc["symbol"],
                        matching_origins=desc["matching_origins"],
                    )
                    seen_p = {(p["db_file"], p["position_id"]) for p in open_pos}
                    for ep in extra_pos:
                        if (ep["db_file"], ep["position_id"]) not in seen_p:
                            open_pos.append(ep)
            if open_pos:
                pos_txt = ", ".join(
                    f"{p.get('position_id')}({p.get('side','').upper()}@{p.get('db_file')})"
                    for p in open_pos[:3]
                )
                raise OpenPositionLockError(
                    f"Open-Position Lock: luồng {fid} đang giữ {len(open_pos)} vị thế OPEN [{pos_txt}] — "
                    f"cấm ghi đè tham số/khung thời gian khi vị thế chưa đóng (fail-closed)."
                )
    except OpenPositionLockError:
        raise
    except Exception as exc:
        raise OpenPositionLockError(
            f"Open-Position Lock (fail-closed): lỗi kiểm tra vị thế mở cho {flow_ids} ({type(exc).__name__}: {exc})."
        ) from exc


def _resolve_seed_target(seed_path: Path | None, db_path: Path | None, eff_root: Path | None = None) -> Path | None:
    if seed_path is not None:
        return Path(seed_path)
    if db_path is None:
        return ((eff_root or BASE_DIR) / "configs" / "flows_seed.json")
    return None


def _validate_finite_float(name: str, value: float, *, min_val: float | None = None, strictly_positive: bool = False) -> float:
    if isinstance(value, bool):
        raise ValueError(f"Tham số {name} phải là số thực, không nhận boolean (nhận {value!r}).")
    fval = float(value)
    if not math.isfinite(fval):
        raise ValueError(f"Tham số {name} phải là số hữu hạn (nhận {value!r}).")
    if strictly_positive and fval <= 0.0:
        raise ValueError(f"Tham số {name} phải > 0 (nhận {value!r}).")
    if min_val is not None and fval < min_val:
        raise ValueError(f"Tham số {name} phải >= {min_val} (nhận {value!r}).")
    return fval


def _validate_positive_int(name: str, value: int) -> int:
    if isinstance(value, bool):
        raise ValueError(f"Tham số {name} phải là số nguyên >= 1 (nhận {value!r}).")
    ival = int(value)
    if ival < 1:
        raise ValueError(f"Tham số {name} phải >= 1 (nhận {value!r}).")
    return ival


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.parent / f".{target.name}.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
    try:
        tmp_path.write_text(content, encoding="utf-8")
        last_err: OSError | None = None
        for attempt in range(6):
            try:
                os.replace(tmp_path, target)
                last_err = None
                break
            except OSError as exc:
                last_err = exc
                time.sleep(0.015 * (attempt + 1))
        if last_err is not None:
            raise last_err
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def _validate_tf_hierarchy(trig_tf: str, setup_tf: str, macro_tf: str, label: str = "") -> None:
    from app.experimental_flows import TIMEFRAMES

    prefix = f"[{label}] " if label else ""
    for role_name, tf_val in (("trigger_tf", trig_tf), ("setup_tf", setup_tf), ("macro_tf", macro_tf)):
        if tf_val not in TIMEFRAMES:
            raise ValueError(f"{prefix}Khung thời gian {role_name}={tf_val!r} không hợp lệ.")
    if not (TIMEFRAMES[trig_tf] < TIMEFRAMES[setup_tf] <= TIMEFRAMES[macro_tf]):
        raise ValueError(
            f"{prefix}Thứ tự khung thời gian không hợp lệ: trigger_tf({trig_tf}) phải < setup_tf({setup_tf}) <= macro_tf({macro_tf})."
        )


def sync_seed_flow_configs(seed_path: Path | None, flow_configs: dict[str, dict]) -> dict:
    if seed_path is None or not flow_configs:
        return {"seed_synced": False, "seed_path": None, "seed_flows": [], "seed_error": None}
    target = Path(seed_path)
    try:
        from tools.radartrading_ops.file_io import _AtomicFileLock

        target.parent.mkdir(parents=True, exist_ok=True)
        lock_file = target.parent / f".{target.name}.lock"
        with _AtomicFileLock(lock_file):
            payload = json.loads(target.read_text(encoding="utf-8")) if target.exists() else {}
            if not isinstance(payload, dict):
                raise ValueError(f"{target.name} không phải JSON object")
            for fid, cfg in flow_configs.items():
                payload[str(fid).upper()] = dict(cfg)
            _atomic_write_text(target, json.dumps(payload, indent=2, ensure_ascii=False))
    except Exception as exc:
        return {"seed_synced": False, "seed_path": str(target), "seed_flows": [], "seed_error": f"{type(exc).__name__}: {exc}"}
    return {"seed_synced": True, "seed_path": str(target), "seed_flows": sorted(str(f).upper() for f in flow_configs), "seed_error": None}


def _seed_status_line(result: dict) -> str:
    if result.get("seed_synced"):
        return f"Đã đồng bộ {', '.join(result.get('seed_flows') or [])} vào {result.get('seed_path')}"
    if result.get("seed_error"):
        return f"LỖI đồng bộ seed ({result['seed_error']}) — chạy lại đồng bộ qua radartrading_apply_verified_update"
    return "Không ghi seed (không có thay đổi hoặc đang dùng DB/JSON tùy chỉnh)"


def _refresh_agent_bus_if_initialized(root: Path = BASE_DIR) -> bool:
    if not (root / "data" / "agent_bus" / "digest_latest.json").is_file():
        return False
    if not (root / "configs" / "flows_seed.json").is_file():
        return False
    try:
        from tools import agent_bus

        agent_bus.build(root, route=False)
        return True
    except Exception:
        return False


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
    changes_path: Path | None = None,
    api_url: str = "http://127.0.0.1:8000",
    log_cooldown: bool = True,
    seed_path: Path | None = None,
    root_dir: Path | None = None,
) -> dict:
    settings = get_settings()
    eff_root = _infer_ops_root(root_dir, db_path=db_path, seed_path=seed_path)
    resolved_db = (
        Path(db_path)
        if db_path is not None
        else (
            (eff_root / "data" / "paper_trading.sqlite3")
            if root_dir is not None
            else Path(settings.paper_db_path)
        )
    )
    if not resolved_db.is_absolute():
        resolved_db = eff_root / resolved_db
    has_l1_req = any(
        v is not None
        for v in (trigger_tf, setup_tf, macro_tf, displacement_mult, buffer_atr_mult, swing_left)
    )
    has_l2_req = any(
        v is not None
        for v in (
            max_penetration_atr,
            min_wick_body_ratio,
            eqh_tolerance_atr,
            l2_enabled,
            l2_timeframe_preset,
            l2_trigger_tf,
            l2_setup_tf,
            l2_macro_tf,
            l2_buffer_atr_mult,
            l2_swing_left,
            l2_min_penetration_atr,
            l2_primary_rr,
            l2_min_opposing_rr,
            l2_max_opposing_rr,
            l2_min_pool_score,
            l2_allow_counter_setup,
        )
    )
    target_core_flows = _resolve_core_slot_target_flows(
        symbol,
        has_l1=(has_l1_req or not has_l2_req),
        has_l2=(has_l2_req or not has_l1_req),
    )
    _enforce_open_position_lock(target_core_flows, eff_root=eff_root, explicit_db=resolved_db)

    store = PaperStore(resolved_db)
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
        updates["displacement_mult"] = round(_validate_finite_float("displacement_mult", displacement_mult, strictly_positive=True), 2)
    if buffer_atr_mult is not None:
        updates["buffer_atr_mult"] = round(_validate_finite_float("buffer_atr_mult", buffer_atr_mult, min_val=0.0), 2)
    if swing_left is not None:
        updates["swing_left"] = _validate_positive_int("swing_left", swing_left)
    if max_penetration_atr is not None:
        updates["max_penetration_atr"] = round(_validate_finite_float("max_penetration_atr", max_penetration_atr, strictly_positive=True), 2)
    if min_wick_body_ratio is not None:
        updates["min_wick_body_ratio"] = round(_validate_finite_float("min_wick_body_ratio", min_wick_body_ratio, min_val=0.0), 2)
    if eqh_tolerance_atr is not None:
        updates["eqh_tolerance_atr"] = round(_validate_finite_float("eqh_tolerance_atr", eqh_tolerance_atr, strictly_positive=True), 3)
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
        updates["l2_buffer_atr_mult"] = round(_validate_finite_float("l2_buffer_atr_mult", l2_buffer_atr_mult, min_val=0.0), 2)
    if l2_swing_left is not None:
        updates["l2_swing_left"] = _validate_positive_int("l2_swing_left", l2_swing_left)
    if l2_min_penetration_atr is not None:
        updates["l2_min_penetration_atr"] = round(_validate_finite_float("l2_min_penetration_atr", l2_min_penetration_atr, min_val=0.0), 4)
    if l2_primary_rr is not None:
        updates["l2_primary_rr"] = round(_validate_finite_float("l2_primary_rr", l2_primary_rr, strictly_positive=True), 2)
    if l2_min_opposing_rr is not None:
        updates["l2_min_opposing_rr"] = round(_validate_finite_float("l2_min_opposing_rr", l2_min_opposing_rr, strictly_positive=True), 2)
    if l2_max_opposing_rr is not None:
        updates["l2_max_opposing_rr"] = round(_validate_finite_float("l2_max_opposing_rr", l2_max_opposing_rr, strictly_positive=True), 2)
    if l2_min_pool_score is not None:
        updates["l2_min_pool_score"] = round(_validate_finite_float("l2_min_pool_score", l2_min_pool_score, min_val=0.0), 2)
    if l2_allow_counter_setup is not None:
        updates["l2_allow_counter_setup"] = bool(l2_allow_counter_setup)

    if updates:
        from app.smc_auto import TIMEFRAME_PRESETS
        next_trig = updates.get("trigger_tf", state.trigger_tf)
        next_setup = updates.get("setup_tf", state.setup_tf)
        next_macro = updates.get("macro_tf", state.macro_tf)
        if any(k in updates for k in ("trigger_tf", "setup_tf", "macro_tf")):
            _validate_tf_hierarchy(next_trig, next_setup, next_macro, f"{symbol}:L1")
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
        if any(k in updates for k in ("l2_trigger_tf", "l2_setup_tf", "l2_macro_tf")):
            _validate_tf_hierarchy(next_l2_trig, next_l2_setup, next_l2_macro, f"{symbol}:L2")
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

    store.save_auto_state(state, symbol=symbol)

    seed_updates: dict[str, dict] = {}
    old_exp_snapshots: dict[str, dict] = {}
    if updates:
        try:
            from app.configs import core_slot_flow_id, get_symbol_profile
            from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, resolve_effective_flow_configs

            sprof = get_symbol_profile(symbol)
            exp_map = {
                c.flow_id.upper(): c
                for c in resolve_effective_flow_configs(db_path=store.db_path, root_dir=eff_root)
            }
            for k_exp, v_exp in exp_map.items():
                old_exp_snapshots[k_exp] = asdict(v_exp)
            base_ids = {c.flow_id.upper() for c in DEFAULT_EXPERIMENTAL_FLOWS}
            s1_fid = core_slot_flow_id(symbol, 1).upper()
            s2_fid = core_slot_flow_id(symbol, 2).upper()

            l1_touch = {"trigger_tf", "setup_tf", "macro_tf", "displacement_mult", "buffer_atr_mult", "swing_left"}
            if sprof is not None and bool(sprof.enable_luong_1) and s1_fid in base_ids and any(k in updates for k in l1_touch):
                cur_c1 = exp_map.get(s1_fid)
                if cur_c1 is not None:
                    c1_upd = {k: updates[k] for k in l1_touch if k in updates}
                    c1_dict = asdict(replace(cur_c1, **c1_upd))
                    store.save_experimental_flow_config(s1_fid, c1_dict)
                    seed_updates[s1_fid] = c1_dict

            l2_map_to_exp = {
                "l2_enabled": "enabled",
                "l2_trigger_tf": "trigger_tf",
                "l2_setup_tf": "setup_tf",
                "l2_macro_tf": "macro_tf",
                "l2_buffer_atr_mult": "buffer_atr_mult",
                "l2_swing_left": "swing_left",
                "l2_min_penetration_atr": "min_penetration_atr",
                "max_penetration_atr": "max_penetration_atr",
                "min_wick_body_ratio": "min_wick_body_ratio",
                "eqh_tolerance_atr": "eqh_tolerance_atr",
                "l2_primary_rr": "primary_rr",
                "l2_min_opposing_rr": "min_opposing_rr",
                "l2_max_opposing_rr": "max_opposing_rr",
                "l2_min_pool_score": "min_pool_score",
                "l2_allow_counter_setup": "allow_counter_setup",
            }
            if sprof is not None and bool(sprof.enable_luong_2) and s2_fid in base_ids and any(k in updates for k in l2_map_to_exp):
                cur_c2 = exp_map.get(s2_fid)
                if cur_c2 is not None:
                    c2_upd = {
                        exp_k: updates[src_k]
                        for src_k, exp_k in l2_map_to_exp.items()
                        if src_k in updates and updates[src_k] is not None
                    }
                    if c2_upd:
                        c2_dict = asdict(replace(cur_c2, **c2_upd))
                        store.save_experimental_flow_config(s2_fid, c2_dict)
                        seed_updates[s2_fid] = c2_dict
        except Exception as exc:
            logger.warning("Không đồng bộ được cấu hình experimental_flow_configs cho %s: %s", symbol, exc)

    seed_info = sync_seed_flow_configs(_resolve_seed_target(seed_path, db_path, eff_root), seed_updates)
    new_state = _state_snapshot(state)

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
    except Exception:
        api_synced = False
        api_message = "Không kết nối được server Live (đã lưu vào DB, sẽ tự nhận khi khởi động app)."

    if seed_updates:
        try:
            from app.config_ledger import append_config_ledger_entry

            for u_fid, u_new in seed_updates.items():
                u_old = old_exp_snapshots.get(u_fid)
                if u_old is not None:
                    append_config_ledger_entry(
                        flow_id=u_fid,
                        symbol=symbol,
                        old_cfg=u_old,
                        new_cfg=u_new,
                        actor="cli_update_smc_params",
                        api_synced=api_synced,
                        data_dir_or_db=store.db_path,
                    )
        except Exception:
            pass

    if log_cooldown:
        try:
            c_path = (
                Path(changes_path)
                if changes_path is not None
                else (eff_root / "data" / "tuning" / "param_changes.jsonl")
            )
            changed_items = [
                (k, old_state.get(k), new_state.get(k))
                for k in new_state
                if old_state.get(k) != new_state.get(k)
            ]
            if changed_items:
                from tools.radartrading_ops.file_io import append_jsonl_lines_locked

                now_iso = datetime.now(timezone.utc).isoformat()
                rows = [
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
                    for param_name, old_val, new_val in changed_items
                ]
                append_jsonl_lines_locked(c_path, rows)
        except Exception:
            pass
        if db_path is None and root_dir is None and changes_path is None and seed_path is None:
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
            _refresh_agent_bus_if_initialized(eff_root)

    return {
        "symbol": symbol,
        "db_path": str(resolved_db),
        "old": old_state,
        "new": new_state,
        "api_synced": api_synced,
        "api_message": api_message,
        **seed_info,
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
    seed_path: Path | None = None,
    root_dir: Path | None = None,
) -> dict:
    from app.experimental_flows import (
        DEFAULT_EXPERIMENTAL_FLOWS,
        _load_legacy_json_flow_overrides,
        _merge_flow_config,
    )
    from app.paper_store import PaperStore

    fid = flow_id.strip().upper()
    base_map = {c.flow_id.upper(): c for c in DEFAULT_EXPERIMENTAL_FLOWS}
    if fid not in base_map:
        raise ValueError(f"Không nhận diện được mã luồng chuyên biệt {flow_id!r} (hỗ trợ: {sorted(base_map)}).")

    use_db = config_path is None
    eff_root = _infer_ops_root(root_dir, db_path=db_path, config_path=config_path, seed_path=seed_path)
    target_db = Path(db_path) if db_path is not None else (eff_root / "data" / "paper_trading.sqlite3")
    if not target_db.is_absolute():
        target_db = (eff_root / target_db).resolve()
    _enforce_open_position_lock([fid], eff_root=eff_root, explicit_db=target_db if use_db else None)

    raw_file: dict = {}
    if use_db:
        cfg_store = PaperStore(target_db)
        cfg_store.initialize()
        raw_file = {**_load_legacy_json_flow_overrides(eff_root), **cfg_store.get_experimental_flow_configs()}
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

    ov_d = raw_file.get(fid, {})
    cur_cfg = _merge_flow_config(base_map[fid], ov_d)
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
        updates["displacement_mult"] = round(_validate_finite_float("displacement_mult", displacement_mult, strictly_positive=True), 2)
    if buffer_atr_mult is not None:
        updates["buffer_atr_mult"] = round(_validate_finite_float("buffer_atr_mult", buffer_atr_mult, min_val=0.0), 2)
    if swing_left is not None:
        updates["swing_left"] = _validate_positive_int("swing_left", swing_left)
    if max_penetration_atr is not None:
        updates["max_penetration_atr"] = round(_validate_finite_float("max_penetration_atr", max_penetration_atr, strictly_positive=True), 2)
    if min_wick_body_ratio is not None:
        updates["min_wick_body_ratio"] = round(_validate_finite_float("min_wick_body_ratio", min_wick_body_ratio, min_val=0.0), 2)
    if eqh_tolerance_atr is not None:
        updates["eqh_tolerance_atr"] = round(_validate_finite_float("eqh_tolerance_atr", eqh_tolerance_atr, strictly_positive=True), 3)

    if any(k in updates for k in ("trigger_tf", "setup_tf", "macro_tf")):
        _validate_tf_hierarchy(
            updates.get("trigger_tf", cur_cfg.trigger_tf),
            updates.get("setup_tf", cur_cfg.setup_tf),
            updates.get("macro_tf", cur_cfg.macro_tf),
            fid,
        )
    new_cfg = replace(cur_cfg, **updates) if updates else cur_cfg
    new_state = asdict(new_cfg)

    out_group = DEFAULT_EXPERIMENTAL_FLOWS if use_db else group_defaults
    out_payload: dict = {}
    for g_base in out_group:
        gk = g_base.flow_id.upper()
        if gk == fid:
            out_payload[gk] = new_state
        elif gk in raw_file:
            out_payload[gk] = asdict(_merge_flow_config(g_base, raw_file[gk]))
        else:
            out_payload[gk] = asdict(g_base)
    for extra_k, extra_v in raw_file.items():
        if extra_k not in out_payload:
            out_payload[extra_k] = extra_v

    if use_db and cfg_store is not None:
        cfg_store.save_all_experimental_flow_configs(out_payload)
        seed_info = sync_seed_flow_configs(_resolve_seed_target(seed_path, db_path, eff_root), {fid: new_state} if updates else {})
        if updates:
            try:
                from app.configs import core_slot_flow_id, get_symbol_profile

                sprof_c = get_symbol_profile(new_cfg.symbol)
                s1_c = core_slot_flow_id(new_cfg.symbol, 1).upper()
                s2_c = core_slot_flow_id(new_cfg.symbol, 2).upper()
                if sprof_c is not None and bool(sprof_c.enable_luong_1) and fid == s1_c:
                    st_c = cfg_store.get_auto_state(new_cfg.symbol)
                    s1_upd = {
                        k: updates[k]
                        for k in ("trigger_tf", "setup_tf", "macro_tf", "displacement_mult", "buffer_atr_mult", "swing_left")
                        if k in updates
                    }
                    if s1_upd:
                        cfg_store.save_auto_state(replace(st_c, **s1_upd), symbol=new_cfg.symbol)
                elif sprof_c is not None and bool(sprof_c.enable_luong_2) and fid == s2_c:
                    st_c = cfg_store.get_auto_state(new_cfg.symbol)
                    s2_map = {
                        "trigger_tf": "l2_trigger_tf",
                        "setup_tf": "l2_setup_tf",
                        "macro_tf": "l2_macro_tf",
                        "buffer_atr_mult": "l2_buffer_atr_mult",
                        "swing_left": "l2_swing_left",
                        "max_penetration_atr": "max_penetration_atr",
                        "min_wick_body_ratio": "min_wick_body_ratio",
                        "eqh_tolerance_atr": "eqh_tolerance_atr",
                    }
                    s2_upd = {s2_map[k]: updates[k] for k in updates if k in s2_map}
                    if s2_upd:
                        cfg_store.save_auto_state(replace(st_c, **s2_upd), symbol=new_cfg.symbol)
            except Exception:
                pass
    else:
        seed_info = sync_seed_flow_configs(None, {})
        _atomic_write_text(target_json, json.dumps(out_payload, indent=2, ensure_ascii=False))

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

    if updates:
        try:
            from app.config_ledger import append_config_ledger_entry

            ledger_anchor = target_db if use_db else target_json.parent
            append_config_ledger_entry(
                flow_id=fid,
                symbol=new_cfg.symbol,
                old_cfg=old_state,
                new_cfg=new_state,
                actor="cli_update_smc_params",
                api_synced=api_synced,
                data_dir_or_db=ledger_anchor,
            )
        except Exception:
            pass

    if log_cooldown:
        try:
            c_path = Path(changes_path) if changes_path is not None else (eff_root / "data" / "tuning" / "param_changes.jsonl")
            changed_items = [
                (k, old_state.get(k), new_state.get(k))
                for k in updates
                if old_state.get(k) != new_state.get(k)
            ]
            if changed_items:
                from tools.radartrading_ops.file_io import append_jsonl_lines_locked

                now_iso = datetime.now(timezone.utc).isoformat()
                rows = [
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
                    for param_name, old_val, new_val in changed_items
                ]
                append_jsonl_lines_locked(c_path, rows)
        except Exception:
            pass
        if config_path is None and db_path is None and root_dir is None and changes_path is None and seed_path is None:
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
            _refresh_agent_bus_if_initialized(eff_root)

    return {
        "symbol": new_cfg.symbol,
        "flow": fid,
        "config_file": str(target_db) if use_db else str(target_json),
        "old": old_state,
        "new": new_state,
        "api_synced": api_synced,
        "api_message": api_message,
        **seed_info,
    }


def enforce_parity_lock(
    flow: str | None,
    symbol: str | None,
    override_reason: str | None,
    root: Path | None = None,
    *,
    l1_only: bool = False,
    l2_only: bool = False,
) -> int:
    eff_root = root or BASE_DIR
    try:
        from tools import agent_bus

        if flow:
            blocking = agent_bus.find_blocking_locks(eff_root, flow=flow, symbol=None)
        elif symbol:
            cand_core = _resolve_core_slot_target_flows(
                symbol,
                has_l1=(not l2_only),
                has_l2=(not l1_only),
            )
            seed_keys: set[str] = set()
            seed_file = eff_root / "configs" / "flows_seed.json"
            if seed_file.is_file():
                try:
                    raw_seed = json.loads(seed_file.read_text(encoding="utf-8"))
                    if isinstance(raw_seed, dict):
                        seed_keys = {str(k).strip().upper() for k in raw_seed.keys()}
                except Exception:
                    seed_keys = set()
            seeded_core = [fc for fc in cand_core if fc in seed_keys]
            if seeded_core:
                blocking = []
                seen_l: set[str] = set()
                for fc in seeded_core:
                    for lk in agent_bus.find_blocking_locks(eff_root, flow=fc, symbol=None):
                        lk_fl = str(lk.get("flow") or "")
                        if lk_fl not in seen_l:
                            seen_l.add(lk_fl)
                            blocking.append(lk)
            else:
                blocking = agent_bus.find_blocking_locks(eff_root, flow=None, symbol=symbol)
        else:
            blocking = []
    except Exception as exc:
        print(f"[✗] Không đọc được khóa parity Agent Bus ({type(exc).__name__}: {exc}) — dừng áp dụng (fail-closed).", file=sys.stderr)
        return 4
    if not blocking:
        return 0
    names = ", ".join(f"{l.get('flow')}({l.get('reason')} từ {l.get('since_utc')})" for l in blocking)
    if not (override_reason and override_reason.strip()):
        print(f"[✗] Luồng đang bị khóa parity: {names}. Điều tra parity và ghi research_journal (kind=parity_investigation) trước, hoặc truyền --override-parity-lock \"<lý do>\".", file=sys.stderr)
        return 4
    agent_bus.append_event(
        agent_bus.BusPaths(eff_root),
        {
            "type": "PARITY_LOCK_OVERRIDE",
            "flow": (flow or "").upper() or None,
            "symbol": symbol,
            "severity": "critical",
            "source": "update_smc_params",
            "reason": override_reason.strip(),
            "locks": [l.get("flow") for l in blocking],
            "dedupe_key": f"PARITY_LOCK_OVERRIDE:{flow or symbol}:{datetime.now(timezone.utc).isoformat()}",
        },
    )
    print(f"[!] VƯỢT KHÓA PARITY {names} — lý do: {override_reason.strip()}", file=sys.stderr)
    return 0


def main() -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser(description="Cập nhật tham số SMC cho bot giao dịch RadarTrading (toàn bộ 34 luồng).")
    parser.add_argument("--symbol", type=str, default=None, help="Symbol cần cập nhật (bắt buộc cho luồng lõi; tùy chọn khi có --flow).")
    parser.add_argument("--flow", type=str, default=None, help="Mã luồng cần cập nhật (X1..X11, B1..B12, G1, G2, G4, E1..E3, J1, T1, O1..O3).")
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
    parser.add_argument("--db-path", type=Path, default=None, help="Đường dẫn SQLite tùy chỉnh.")
    parser.add_argument("--seed-path", type=Path, default=None, help="Đường dẫn flows_seed.json tùy chỉnh.")
    parser.add_argument("--no-log-cooldown", action="store_true", help="Không ghi vào param_changes.jsonl (dùng khi chuyển đổi profile hệ thống).")
    parser.add_argument("--override-parity-lock", type=str, default=None, help="Lý do bắt buộc khi vượt khóa LOGIC_PARITY_ALERT của Agent Bus (ghi sự kiện kiểm toán).")
    args = parser.parse_args()

    has_l1_cli = any(
        v is not None
        for v in (args.trigger_tf, args.setup_tf, args.macro_tf, args.displacement, args.sl_buffer, args.swing_left)
    )
    has_l2_cli = any(
        v is not None
        for v in (
            args.max_penetration,
            args.min_wick_ratio,
            args.eqh_tolerance,
            args.l2_enabled,
            args.l2_preset,
            args.l2_trigger_tf,
            args.l2_setup_tf,
            args.l2_macro_tf,
            args.l2_sl_buffer,
            args.l2_swing_left,
            args.l2_min_penetration,
            args.l2_primary_rr,
            args.l2_min_opposing_rr,
            args.l2_max_opposing_rr,
            args.l2_min_pool_score,
            args.l2_allow_counter_setup,
        )
    )
    cli_root = _infer_ops_root(None, db_path=args.db_path, seed_path=args.seed_path)
    lock_rc = enforce_parity_lock(
        args.flow,
        args.symbol,
        args.override_parity_lock,
        root=cli_root,
        l1_only=(has_l1_cli and not has_l2_cli),
        l2_only=(has_l2_cli and not has_l1_cli),
    )
    if lock_rc != 0:
        return lock_rc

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
        try:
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
                db_path=args.db_path,
                seed_path=args.seed_path,
                log_cooldown=not args.no_log_cooldown,
            )
        except OpenPositionLockError as exc:
            print(f"[✗] {exc}", file=sys.stderr)
            return 3
        except ValueError as exc:
            print(f"[✗] {exc}", file=sys.stderr)
            return 2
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
        print(f"  • Seed JSON         : {_seed_status_line(result)}")
        print(f"  • Live Engine       : {result.get('api_message', 'OK')}")
        print("=" * 60)
        return 0

    if not args.symbol:
        parser.error("Cần truyền --symbol (hoặc truyền --flow cho luồng chuyên biệt).")

    try:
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
            db_path=args.db_path,
            seed_path=args.seed_path,
            log_cooldown=not args.no_log_cooldown,
        )
    except OpenPositionLockError as exc:
        print(f"[✗] {exc}", file=sys.stderr)
        return 3
    except ValueError as exc:
        print(f"[✗] {exc}", file=sys.stderr)
        return 2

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
    print(f"  • SQLite DB         : Đã lưu thành công vào {result.get('db_path', 'data/paper_trading.sqlite3')}")
    print(f"  • Seed JSON         : {_seed_status_line(result)}")
    print(f"  • Live Engine       : {result.get('api_message', 'OK')}")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
