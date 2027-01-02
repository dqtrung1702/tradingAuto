from __future__ import annotations

import argparse
import bisect
import hashlib
import json
import math
import os
import sqlite3
import stat
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")
    except (AttributeError, ValueError):
        pass

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts import research_journal as rj
from tools.radartrading_ops.file_io import _AtomicFileLock, _replace_with_retry, sqlite_readonly_uri

DIGEST_SCHEMA = "agent_bus.digest/v1"
CARD_SCHEMA = "agent_bus.flow_card/v1"
EVENT_SCHEMA = "agent_bus.event/v1"
TASKS_SCHEMA = "agent_bus.tasks/v1"
LOCKS_SCHEMA = "agent_bus.locks/v1"

SEVERITY_RANK: dict[str, int] = {"info": 1, "warn": 2, "high": 3, "critical": 4}

FLAG_RULES: dict[str, tuple[str, str | None]] = {
    "PARITY_LOCKED": ("critical", None),
    "PARITY_LOGIC_ALERT": ("critical", "parity_investigation"),
    "DEMOTE_CANDIDATE": ("high", "autopsy"),
    "CREEPING_SL": ("high", "autopsy"),
    "PROMOTE_READY": ("high", "parity_investigation"),
    "CONFIG_DRIFTED": ("high", "config_change"),
    "LIFECYCLE_DRIFT": ("warn", "parity_investigation"),
    "REVIEW_DUE": ("warn", "rollback_test"),
    "IN_PROGRESS_STALE": ("warn", None),
    "CANDIDATE_PREVIOUSLY_REJECTED": ("warn", None),
    "LOSING_STREAK": ("warn", None),
    "DATA_DEGRADED": ("warn", None),
    "LOW_SAMPLE_BLEED": ("warn", "tournament"),
    "PENDING_RUNTIME_SYNC": ("info", None),
    "PARITY_RESOLVED_PENDING_REAUDIT": ("info", None),
    "TUNING_CANDIDATE": ("info", None),
    "SL_DRIFT_WATCH": ("info", None),
}

TASK_COMPLETION_KINDS: dict[str, frozenset[str]] = {
    "parity_investigation": frozenset({"parity_investigation"}),
    "autopsy": frozenset({"autopsy", "deep_audit", "ab_test", "tournament", "rnd", "walk_forward", "plateau"}),
    "rollback_test": frozenset({"rollback_test", "ab_test", "deep_audit"}),
    "config_change": frozenset({"config_change"}),
    "tournament": frozenset({"tournament", "ab_test", "rnd", "plateau", "walk_forward"}),
    "ab_test": frozenset({"ab_test", "tournament", "rnd", "plateau", "walk_forward"}),
    "rnd": frozenset({"rnd", "deep_audit", "ab_test", "tournament", "plateau", "walk_forward"}),
    "deep_audit": frozenset({"deep_audit", "autopsy", "rnd"}),
}
OPEN_TASK_STATUSES: frozenset[str] = frozenset({"OPEN", "CLAIMED"})
LOCK_RELEASE_VERDICTS: frozenset[str] = frozenset({"ADOPTED", "REJECTED", "MONITOR"})
CONCLUDED_VERDICTS: frozenset[str] = frozenset({"ADOPTED", "REJECTED", "INCONCLUSIVE", "MONITOR"})
DEFAULT_TASK_TTL_DAYS = 14
EVENT_RETENTION_DAYS = 60
REJECTED_LOOKBACK_DAYS = 90
IN_PROGRESS_STALE_DAYS = 14
LOSING_STREAK_MIN = 3
DETAIL_SECTIONS: tuple[str, ...] = ("tuning", "parity", "promotion", "journal", "drift", "report", "boss", "ledger", "manifests")
MANIFESTS_SCHEMA = "agent_bus.manifests/v1"
NON_STRATEGY_PROMO_PARAMS: frozenset[str] = frozenset(
    {
        "flow_id",
        "name",
        "db_path",
        "initial_balance",
        "enabled",
        "l2_enabled",
        "live_mode",
        "l1_live_mode",
        "l2_live_mode",
        "execution_mode",
        "requested_mode",
        "timeframe_preset",
        "l2_timeframe_preset",
    }
)
PARAM_ALIASES: dict[str, tuple[str, ...]] = {
    "displacement_mult": ("displacement_mult", "displacement"),
    "max_penetration_atr": ("max_penetration_atr", "max-penetration", "max_penetration"),
    "min_wick_body_ratio": ("min_wick_body_ratio", "min-wick-ratio", "min_wick_ratio"),
    "eqh_tolerance_atr": ("eqh_tolerance_atr", "eqh-tolerance", "eqh_tolerance"),
    "swing_left": ("swing_left", "swing-left"),
}

ConfigResolver = Callable[[], tuple[dict[str, dict[str, Any]], str, list[str]]]


class BusError(RuntimeError):
    pass


class BusPaths:
    def __init__(self, root: Path | None = None) -> None:
        self.root = Path(root or ROOT_DIR).resolve()
        self.bus = self.root / "data" / "agent_bus"
        self.digest = self.bus / "digest_latest.json"
        self.cards = self.bus / "flow_cards"
        self.events = self.bus / "events.jsonl"
        self.tasks = self.bus / "tasks.json"
        self.locks = self.bus / "locks.json"
        self.manifests_index = self.bus / "manifests_index.json"
        self.history = self.bus / "history"
        self.promotion_input = self.bus / "inputs" / "promotion_latest.json"
        self.seed = self.root / "configs" / "flows_seed.json"
        self.recommendations = self.root / "data" / "tuning" / "recommendations.json"
        self.parity = self.root / "scratch" / "parity_audits" / "latest_drift.json"
        self.state = self.root / "data" / "routine_context_state.json"
        self.monthly = self.root / "data" / "tuning" / "monthly_audit_summary.json"
        self.journal = self.root / "data" / "research" / "research_journal.jsonl"
        self.param_changes = self.root / "data" / "tuning" / "param_changes.jsonl"
        self.config_ledger = self.root / "data" / "tuning" / "config_ledger.jsonl"
        self.live_journal = self.root / "data" / "tuning" / "live_journal.jsonl"
        self.datasets = self.root / "data" / "tuning" / "datasets"
        self.boss_reviews = self.root / "data" / "boss_reviews.jsonl"
        self.boss_db = self.root / "data" / "boss_paper.db"
        self.tuning_md = self.root / "reports" / "tuning_report_latest.md"

    def source_map(self) -> dict[str, Path]:
        return {
            "flows_seed": self.seed,
            "recommendations": self.recommendations,
            "parity": self.parity,
            "promotion": self.promotion_input,
            "routine_state": self.state,
            "monthly": self.monthly,
            "research_journal": self.journal,
            "param_changes": self.param_changes,
            "config_ledger": self.config_ledger,
        }

    def rel(self, path: Path) -> str:
        try:
            return path.resolve().relative_to(self.root).as_posix()
        except ValueError:
            return str(path)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).replace(microsecond=0).isoformat()


def _parse_ts(raw: Any) -> datetime | None:
    if raw is None or raw == "":
        return None
    txt = str(raw).strip()
    if not txt:
        return None
    if txt.endswith("Z"):
        txt = txt[:-1] + "+00:00"
    try:
        ts = datetime.fromisoformat(txt)
    except (TypeError, ValueError):
        return None
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _sha16(path: Path) -> str | None:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()[:16]
    except OSError:
        return None


def _num(val: Any, nd: int = 3) -> float | int | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, int):
        return val
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if f != f or f in (float("inf"), float("-inf")):
        return None
    return round(f, nd)


def _clip(text: Any, limit: int) -> str:
    s = " ".join(str(text or "").split())
    return s if len(s) <= limit else s[: max(0, limit - 1)] + "…"


def _dumps_compact(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str)


def _write_json_atomic(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}")
    try:
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
        _replace_with_retry(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass


def load_source(path: Path, paths: BusPaths, *, jsonl: bool = False) -> tuple[Any, dict[str, Any]]:
    meta: dict[str, Any] = {"path": paths.rel(path), "status": "missing", "sha16": None, "mtime_utc": None}
    if not path.exists():
        return None, meta
    meta["sha16"] = _sha16(path)
    meta["mtime_utc"] = _iso(datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc))
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
        if jsonl:
            rows: list[dict[str, Any]] = []
            bad = 0
            for line in text.splitlines():
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    bad += 1
                    continue
                if isinstance(obj, dict):
                    rows.append(obj)
                else:
                    bad += 1
            meta["status"] = "ok"
            meta["bad_lines"] = bad
            return rows, meta
        data = json.loads(text)
    except (OSError, json.JSONDecodeError) as exc:
        meta["status"] = "invalid"
        meta["error"] = _clip(f"{type(exc).__name__}: {exc}", 200)
        return None, meta
    meta["status"] = "ok"
    return data, meta


def _load_json_file(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise BusError(f"File bus hỏng, cần kiểm tra thủ công: {path} ({exc})") from exc


def _entry_flows(entry: dict[str, Any]) -> set[str]:
    return {str(f).upper() for f in entry.get("flows") or []}


def _entry_matches_flow(entry: dict[str, Any], flow: str, *, allow_all: bool = True) -> bool:
    flows = _entry_flows(entry)
    return flow in flows or (allow_all and rj.ALL_FLOWS_TOKEN in flows)


def _stats_compact(st: dict[str, Any] | None) -> dict[str, Any]:
    st = st or {}
    out = {
        "n": _num(st.get("n"), 0),
        "wr": _num(st.get("wr"), 1),
        "pf": _num(st.get("pf"), 2),
        "net_usc": _num(st.get("net_usc"), 0),
        "max_dd_usd": _num(st.get("max_dd_usd"), 2),
    }
    return {k: v for k, v in out.items() if v is not None}


def _verdict_flags(verdict: str) -> list[str]:
    v = (verdict or "").upper()
    if v.startswith("DEMOTE"):
        return ["DEMOTE_CANDIDATE"]
    if v.startswith("PROMOTE"):
        return ["PROMOTE_READY"]
    return []


def _param_mentioned(param: str, text: str) -> bool:
    low = text.lower()
    return any(alias.lower() in low for alias in PARAM_ALIASES.get(param, (param,)))


def _resolve_roster(seed: Any, recs: Any, state: Any, runtime: dict[str, dict[str, Any]] | None = None) -> dict[str, dict[str, Any]]:
    roster: dict[str, dict[str, Any]] = {}
    if isinstance(seed, dict):
        for fid, cfg in seed.items():
            if isinstance(cfg, dict):
                roster[str(fid).upper()] = {
                    "symbol": str(cfg.get("symbol") or ""),
                    "enabled": bool(cfg.get("enabled", True)),
                    "live_mode": bool(cfg.get("live_mode", False)),
                    "name": str(cfg.get("name") or ""),
                }
    spec = (recs or {}).get("specialized_flows") if isinstance(recs, dict) else None
    if isinstance(spec, dict):
        for fid, f in spec.items():
            slot = roster.setdefault(str(fid).upper(), {"symbol": str(f.get("symbol") or ""), "enabled": True, "live_mode": False, "name": ""})
            if "enabled" in f:
                slot["enabled"] = bool(f.get("enabled"))
            if "live_mode" in f:
                slot["live_mode"] = bool(f.get("live_mode"))
            slot["name"] = slot.get("name") or str(f.get("name") or "")
    runtime_mode_flows: set[str] = set()
    for fid, cfg in (runtime or {}).items():
        slot = roster.get(str(fid).upper())
        if slot is None or not isinstance(cfg, dict):
            continue
        if "enabled" in cfg:
            slot["enabled"] = bool(cfg.get("enabled"))
        if "live_mode" in cfg:
            slot["live_mode"] = bool(cfg.get("live_mode"))
            runtime_mode_flows.add(str(fid).upper())
    modes = (state or {}).get("flow_modes") if isinstance(state, dict) else None
    for fid, slot in roster.items():
        mode = None
        role = None
        if isinstance(modes, dict):
            info = modes.get(f"{slot['symbol']}:{fid}")
            if isinstance(info, dict):
                mode = info.get("mode")
                role = info.get("role")
        if fid in runtime_mode_flows:
            mode = "LIVE" if slot.get("live_mode") else "PAPER"
        if not slot.get("enabled", True):
            mode = "OFF"
        slot["mode"] = str(mode or ("LIVE" if slot.get("live_mode") else "PAPER")).upper()
        slot["role"] = role
    return roster


def _tuning_block(flow_rec: dict[str, Any] | None) -> tuple[dict[str, Any], dict[str, Any]]:
    if not isinstance(flow_rec, dict):
        return {}, {"candidates": [], "near_misses": [], "apply": []}
    base = flow_rec.get("baseline") or {}
    perf = {
        "window_days": flow_rec.get("window_days"),
        "status": flow_rec.get("status"),
        "coverage_ok": flow_rec.get("coverage_ok"),
        "n": _num(base.get("n"), 0),
        "exp": _num(base.get("exp")),
        "pf": _num(base.get("pf"), 2),
        "wr": _num(base.get("wr"), 3),
        "sum_r": _num(base.get("sum_r"), 2),
        "max_dd": _num(base.get("max_dd"), 2),
        "oos_n": _num(base.get("oos_n"), 0),
    }
    candidates: list[dict[str, Any]] = []
    near: list[dict[str, Any]] = []
    for param, d in (flow_rec.get("decisions") or {}).items():
        if not isinstance(d, dict):
            continue
        row = {
            "param": param,
            "live": d.get("live"),
            "to": d.get("to"),
            "decision": d.get("decision"),
            "d_exp": _num(d.get("delta_exp_r")),
            "d_sum": _num(d.get("delta_sum_r"), 2),
            "affected": _num(d.get("affected_trades"), 0),
            "mode": d.get("trigger_mode"),
        }
        if d.get("decision") == "change" and not d.get("failed"):
            row["cli"] = d.get("cli")
            candidates.append(row)
        elif (row["d_exp"] or 0) > 0:
            row["failed"] = [_clip(x, 60) for x in (d.get("failed") or [])[:3]]
            near.append(row)
    near.sort(key=lambda r: -(r["d_exp"] or 0))
    apply_cmds = [a if isinstance(a, str) else _dumps_compact(a) for a in (flow_rec.get("apply") or [])]
    return {k: v for k, v in perf.items() if v is not None}, {"candidates": candidates, "near_misses": near[:2], "apply": apply_cmds}


def _parity_block(flow: str, parity: Any) -> dict[str, Any]:
    if not isinstance(parity, dict):
        return {"covered": False, "report": "missing"}
    per_flow = parity.get("per_flow") or {}
    row = per_flow.get(flow)
    out: dict[str, Any] = {
        "run_id": parity.get("run_id"),
        "window": [parity.get("start_utc"), parity.get("end_utc")],
        "covered": isinstance(row, dict),
    }
    if isinstance(row, dict):
        out["counts"] = {
            k: int(row.get(k) or 0)
            for k in ("MATCHED_CLEAN", "EXECUTION_COST_DRIFT", "LIFECYCLE_DRIFT", "BT_ONLY_DATA_OR_GATE", "LOGIC_PARITY_ALERT")
            if int(row.get(k) or 0)
        }
    return out


def _promotion_index(promo: Any, monthly: Any) -> tuple[dict[str, dict[str, Any]], str | None, set[str], datetime | None]:
    creeping: set[str] = set()
    if isinstance(promo, dict) and isinstance(promo.get("scorecard"), list):
        for c in promo.get("creeping_sl_alerts") or []:
            if isinstance(c, dict) and c.get("flow_id"):
                creeping.add(str(c["flow_id"]).upper())
        gen_ts = _parse_ts(promo.get("generated_at_utc") or promo.get("generated_at"))
        return {str(c.get("flow_id")).upper(): c for c in promo["scorecard"] if isinstance(c, dict)}, "promotion", creeping, gen_ts
    if isinstance(monthly, dict) and isinstance(monthly.get("flow_promotion_scorecard"), list):
        gen_ts = _parse_ts(monthly.get("generated_at_utc") or monthly.get("generated_at"))
        return {str(c.get("flow_id")).upper(): c for c in monthly["flow_promotion_scorecard"] if isinstance(c, dict)}, "monthly", creeping, gen_ts
    return {}, None, creeping, None


def _change_matches_flow(change_row: dict[str, Any], flow: str, symbol: str | None) -> bool:
    raw_flow = str(change_row.get("flow") or "").strip().upper()
    if raw_flow:
        if raw_flow in ("L1", "L2") and symbol:
            try:
                from app.configs import core_slot_flow_id

                slot = 1 if raw_flow == "L1" else 2
                return core_slot_flow_id(symbol.strip().upper(), slot).upper() == flow
            except Exception:
                return False
        return raw_flow == flow
    sym_c = str(change_row.get("symbol") or "").strip().upper()
    if not sym_c or not symbol or sym_c != symbol.strip().upper():
        return False
    try:
        from app.routine_state import _resolve_param_change_target_flows

        return flow in _resolve_param_change_target_flows(change_row)
    except Exception:
        return False


def _latest_strategy_change_for_flow(
    flow: str,
    symbol: str | None,
    entries: list[dict[str, Any]],
    changes: list[dict[str, Any]],
    ledger_rows: list[dict[str, Any]] | None = None,
) -> tuple[datetime | None, str | None]:
    best_ts: datetime | None = None
    best_reason: str | None = None
    for c in changes:
        param = str(c.get("param") or "").strip()
        if not param or param in NON_STRATEGY_PROMO_PARAMS:
            continue
        if "old" in c and "new" in c and c.get("old") == c.get("new"):
            continue
        if not _change_matches_flow(c, flow, symbol):
            continue
        ts = _parse_ts(c.get("logged_at"))
        if ts is not None and (best_ts is None or ts > best_ts):
            best_ts = ts
            best_reason = f"param_change:{param}@{str(c.get('logged_at'))[:16]}"
    for lv in ledger_rows or []:
        if not isinstance(lv, dict):
            continue
        if str(lv.get("flow") or "").strip().upper() != flow:
            continue
        if not bool(lv.get("strategy_changed")):
            continue
        old_h = str(lv.get("old_hash") or "").strip()
        new_h = str(lv.get("new_hash") or "").strip()
        if old_h and new_h and old_h == new_h:
            continue
        strat_keys = [
            str(k)
            for k in (lv.get("changed_keys") or [])
            if str(k).strip() and str(k) not in NON_STRATEGY_PROMO_PARAMS
        ]
        if not strat_keys:
            continue
        ts_l = _parse_ts(lv.get("logged_at_utc") or lv.get("logged_at"))
        if ts_l is not None and (best_ts is None or ts_l > best_ts):
            best_ts = ts_l
            best_reason = f"config_ledger:{','.join(strat_keys[:3])}@{str(lv.get('logged_at_utc') or '')[:16]}"
    for e in entries:
        if str(e.get("verdict") or "").upper() != "ADOPTED" or not bool(e.get("applied")):
            continue
        if str(e.get("kind") or "").lower() == "parity_investigation":
            continue
        if not _entry_matches_flow(e, flow, allow_all=False):
            continue
        has_ck = "config_changed_keys" in e and isinstance(e.get("config_changed_keys"), dict)
        if has_ck:
            ck = [k for k in ((e.get("config_changed_keys") or {}).get(flow) or []) if str(k) not in NON_STRATEGY_PROMO_PARAMS]
            if not ck:
                b_cfg = (e.get("config_before") or {}).get(flow) if isinstance(e.get("config_before"), dict) else None
                e_hash = (e.get("config_hash") or {}).get(flow) if isinstance(e.get("config_hash"), dict) else None
                if not (isinstance(b_cfg, dict) and e_hash and rj.strategy_hash(b_cfg) != str(e_hash)):
                    continue
        ts = _parse_ts(e.get("logged_at_utc"))
        if ts is not None and (best_ts is None or ts > best_ts):
            best_ts = ts
            best_reason = f"journal:{e.get('id')}"
    return best_ts, best_reason


def _promotion_superseded_by(
    flow: str,
    symbol: str | None,
    entry: dict[str, Any] | None,
    promo_ts: datetime | None,
    current_hash: str | None,
    entries: list[dict[str, Any]],
    changes: list[dict[str, Any]],
    ledger_rows: list[dict[str, Any]] | None = None,
) -> str | None:
    if not isinstance(entry, dict) or not entry:
        return None
    entry_hash = entry.get("config_hash")
    if entry_hash and current_hash and str(entry_hash) != str(current_hash):
        return f"config_hash:{entry_hash}->{current_hash}"
    if promo_ts is None:
        return None
    chg_ts, chg_reason = _latest_strategy_change_for_flow(flow, symbol, entries, changes, ledger_rows)
    if chg_ts is not None and chg_ts > promo_ts:
        return chg_reason
    return None


def _promotion_block(
    entry: dict[str, Any] | None,
    source: str | None,
    *,
    mode: str | None = None,
    superseded_by: str | None = None,
) -> dict[str, Any]:
    if not isinstance(entry, dict):
        return {}
    if superseded_by:
        mode_up = str(mode or entry.get("configured_mode") or "").upper()
        warmup_verdict = (
            "OFF"
            if mode_up == "OFF"
            else ("LIVE_WARMING_UP" if mode_up == "LIVE" else "ACCUMULATING_PAPER")
        )
        return {
            "source": source,
            "verdict": warmup_verdict,
            "stale_verdict": entry.get("verdict"),
            "superseded": True,
            "superseded_by": superseded_by,
            "sl_drift": "INSUFFICIENT_SAMPLE",
            "sl_alert": False,
            "note": _clip(
                f"Đã vô hiệu phán quyết cũ ({entry.get('verdict')}) sau cập nhật cấu hình ({superseded_by}); tích lũy mẫu kỳ mới.",
                160,
            ),
        }
    drift = entry.get("sl_drift") or {}
    out: dict[str, Any] = {
        "source": source,
        "verdict": entry.get("verdict"),
        "live": _stats_compact(entry.get("live_stats")),
        "paper": _stats_compact(entry.get("paper_stats")),
        "sl_drift": drift.get("drift_status"),
        "sl_alert": bool(drift.get("alert")),
        "note": _clip(entry.get("note"), 160),
    }
    if entry.get("epoch_since_utc"):
        out["epoch_since_utc"] = str(entry["epoch_since_utc"])[:16]
    return out


def _journal_block(flow: str, entries: list[dict[str, Any]], now: datetime) -> dict[str, Any]:
    mine = sorted((e for e in entries if _entry_matches_flow(e, flow)), key=rj._entry_sort_epoch_us, reverse=True)
    recent = [
        {
            "id": e.get("id"),
            "at": str(e.get("logged_at_utc") or "")[:16],
            "kind": e.get("kind"),
            "verdict": e.get("verdict"),
            "title": _clip(e.get("title"), 100),
            "proven": _clip(e.get("params_proven"), 100) or None,
        }
        for e in mine[:5]
    ]
    rejected: list[dict[str, Any]] = []
    review_due: list[str] = []
    stale: list[str] = []
    recent_concluded_14d = False
    for e in mine:
        ts = _parse_ts(e.get("logged_at_utc"))
        if ts is not None and ts >= now - timedelta(days=14) and e.get("verdict") in ("ADOPTED", "REJECTED", "MONITOR"):
            recent_concluded_14d = True
        if e.get("verdict") == "REJECTED" and ts is not None and ts >= now - timedelta(days=REJECTED_LOOKBACK_DAYS):
            rejected.append(
                {
                    "id": e.get("id"),
                    "at": str(e.get("logged_at_utc") or "")[:16],
                    "tested": _clip(e.get("params_tested"), 160),
                    "config_hash": (e.get("config_hash") or {}).get(flow),
                }
            )
        review_ts = _parse_ts(e.get("review_after_utc"))
        if e.get("verdict") in ("ADOPTED", "MONITOR") and review_ts is not None and review_ts <= now:
            review_due.append(str(e.get("id")))
        if e.get("verdict") == "IN_PROGRESS" and ts is not None and ts <= now - timedelta(days=IN_PROGRESS_STALE_DAYS):
            stale.append(str(e.get("id")))
    return {
        "recent": recent,
        "rejected": rejected,
        "review_due": review_due,
        "stale_in_progress": stale,
        "recent_concluded_14d": recent_concluded_14d,
    }


def _ops_block(
    flow: str,
    state: Any,
    changes: list[dict[str, Any]],
    now: datetime,
    *,
    symbol: str | None = None,
    entries: list[dict[str, Any]] | None = None,
    ledger_rows: list[dict[str, Any]] | None = None,
    gate_stats: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    chg_ts, _ = _latest_strategy_change_for_flow(flow, symbol, entries or [], changes, ledger_rows)
    state_ts = _parse_ts((state or {}).get("updated_at_utc")) if isinstance(state, dict) else None
    health = (state or {}).get("rolling_7d_health") if isinstance(state, dict) else None
    if isinstance(health, dict):
        for s in health.get("losing_streak_flows") or []:
            if isinstance(s, dict) and str(s.get("flow")).upper() == flow:
                ref_ts = _parse_ts(s.get("last_closed_utc")) or state_ts
                if chg_ts is not None and ref_ts is not None and chg_ts > ref_ts:
                    break
                out["losing_streak"] = int(s.get("streak") or 0)
        gates = [
            {"gate": g.get("gate"), "n": g.get("count")}
            for g in health.get("top_blocked_gates_24h") or []
            if isinstance(g, dict) and str(g.get("flow")).upper() == flow
        ]
        if gates:
            out["blocked_24h"] = gates
    if gate_stats:
        out["gate_stats_14d"] = gate_stats
    recent_changes = []
    latest_sync_ts: datetime | None = None
    latest_sync_ok: bool | None = None
    latest_sync_source: str | None = None
    latest_sync_detail: str | None = None
    for c in changes:
        if not _change_matches_flow(c, flow, symbol):
            continue
        ts = _parse_ts(c.get("logged_at"))
        if ts is not None and "api_synced" in c and isinstance(c.get("api_synced"), bool):
            if latest_sync_ts is None or ts >= latest_sync_ts:
                latest_sync_ts = ts
                latest_sync_ok = bool(c["api_synced"])
                latest_sync_source = "param_changes"
                latest_sync_detail = str(c.get("param") or "").strip() or None
        if str(c.get("flow") or "").upper() != flow:
            continue
        if ts is None or ts < now - timedelta(days=30):
            continue
        recent_changes.append({"at": str(c.get("logged_at"))[:16], "param": c.get("param"), "old": c.get("old"), "new": c.get("new")})
    if recent_changes:
        out["param_changes_30d"] = recent_changes
    ledger_recent = []
    for lv in ledger_rows or []:
        if str(lv.get("flow") or "").upper() != flow:
            continue
        ts_l = _parse_ts(lv.get("logged_at_utc"))
        if ts_l is not None and isinstance(lv.get("api_synced"), bool):
            if latest_sync_ts is None or ts_l >= latest_sync_ts:
                latest_sync_ts = ts_l
                latest_sync_ok = bool(lv["api_synced"])
                latest_sync_source = str(lv.get("actor") or "config_ledger")
                keys_l = [str(k) for k in (lv.get("changed_keys") or [])[:3] if k]
                latest_sync_detail = ",".join(keys_l) if keys_l else None
        if ts_l is None or ts_l < now - timedelta(days=30):
            continue
        ledger_recent.append(
            {
                "at": str(lv.get("logged_at_utc") or "")[:16],
                "actor": lv.get("actor"),
                "keys": (lv.get("changed_keys") or [])[:5],
                "api_synced": lv.get("api_synced"),
            }
        )
    if ledger_recent:
        out["ledger_30d"] = ledger_recent[-5:]
    if latest_sync_ok is False:
        out["pending_runtime_sync"] = True
        ts_label = _iso(latest_sync_ts)[:16] if latest_sync_ts is not None else "unknown"
        src_label = latest_sync_source or "config_update"
        key_label = f"({latest_sync_detail})" if latest_sync_detail else ""
        out["pending_runtime_sync_reason"] = (
            f"{src_label}{key_label}@{ts_label} had api_synced=false; "
            "FastAPI runtime auto-reloads SQLite within 5s when running"
        )
    return out


def _tf_minutes_bus(tf: str | None) -> int:
    raw = str(tf or "").strip()
    if not raw:
        return 15
    if raw == "1M":
        return 43200
    t = raw.lower()
    if t.endswith("min") and t[:-3].isdigit():
        return max(1, int(t[:-3]))
    if t.endswith("h") and t[:-1].isdigit():
        return max(1, int(t[:-1]) * 60)
    if t.endswith("d") and t[:-1].isdigit():
        return max(1, int(t[:-1]) * 1440)
    if t.endswith("w") and t[:-1].isdigit():
        return max(1, int(t[:-1]) * 10080)
    if t.endswith("m") and t[:-1].isdigit():
        return max(1, int(t[:-1]))
    return 15


def _filter_flow_dataset_signals_bus(
    df: Any,
    eff_p: dict[str, Any],
    sym_u: str,
    pk: str,
    pd_mod: Any,
) -> Any:
    import numpy as _np

    sub = df
    if "out_flow" in sub.columns:
        sub = sub[sub["out_flow"] != "SKIP"]
        if sub.empty:
            return sub
    if "swing_left" in sub.columns and eff_p.get("swing_left") is not None:
        sl_v = int(eff_p["swing_left"])
        if (sub["swing_left"] == sl_v).any():
            sub = sub[sub["swing_left"] == sl_v]
            if sub.empty:
                return sub
    if "tol" in sub.columns and eff_p.get("eqh_tolerance_atr") is not None:
        tol_v = float(eff_p["eqh_tolerance_atr"])
        tol_s = pd_mod.to_numeric(sub["tol"], errors="coerce")
        sub = sub[tol_s.isna() | (tol_s < 0) | _np.isclose(tol_s.fillna(-1.0), tol_v)]
        if sub.empty:
            return sub

    is_sfp_kind = pk in ("sfp_sweep", "key_liquidity_sfp")
    is_div_kind = pk == "swing_sweep_div"
    is_flip_kind = pk == "liq_flip_retest"

    if "pool_score" in sub.columns and (is_sfp_kind or float(eff_p.get("min_pool_score") or 0.0) > 0.0):
        ps_s = pd_mod.to_numeric(sub["pool_score"], errors="coerce")
        if ps_s.notna().any():
            plan_min = 0.0
            wknd_min = 0.0
            if is_sfp_kind and sym_u:
                try:
                    from app.configs import DEFAULT_MIN_POOL_SCORE, get_plan_profile

                    p_prof = get_plan_profile(sym_u)
                    plan_min = float(p_prof.base_min_pool_score) if p_prof is not None else float(DEFAULT_MIN_POOL_SCORE)
                    wknd_min = float(p_prof.weekend_min_pool_score) if p_prof is not None else plan_min
                except Exception:
                    plan_min = 2.5
                    wknd_min = 2.5
            base_req = max(plan_min, float(eff_p.get("min_pool_score") or 0.0))
            if is_sfp_kind and wknd_min > base_req and "entry_time" in sub.columns:
                et_s = pd_mod.to_datetime(sub["entry_time"], utc=True, errors="coerce")
                req_arr = _np.where(et_s.dt.weekday >= 5, wknd_min, base_req)
                sub = sub[ps_s.isna() | (ps_s >= req_arr)]
            else:
                sub = sub[ps_s.isna() | (ps_s >= base_req)]
            if sub.empty:
                return sub

    if "pen_atr" in sub.columns:
        pen_s = pd_mod.to_numeric(sub["pen_atr"], errors="coerce")
        if pen_s.notna().any():
            if is_sfp_kind or is_div_kind:
                min_pen = float(eff_p.get("min_penetration_atr") if eff_p.get("min_penetration_atr") is not None else (0.025 if is_sfp_kind else 0.04))
                if is_sfp_kind:
                    min_pen = max(0.025, min_pen)
                max_pen = float(eff_p.get("max_penetration_atr") if eff_p.get("max_penetration_atr") is not None else 1.0)
                sub = sub[pen_s.isna() | ((pen_s >= min_pen) & (pen_s <= max_pen))]
            elif is_flip_kind and eff_p.get("max_penetration_atr") is not None:
                max_pen_f = float(eff_p["max_penetration_atr"])
                mid_s = pd_mod.to_numeric(sub["mid_deep_atr"], errors="coerce") if "mid_deep_atr" in sub.columns else pen_s
                sub = sub[(pen_s.isna() | (pen_s <= max_pen_f)) & (mid_s.isna() | (mid_s <= max_pen_f))]
            elif eff_p.get("max_penetration_atr") is not None and not pk:
                max_pen_g = float(eff_p["max_penetration_atr"])
                sub = sub[pen_s.isna() | (pen_s <= max_pen_g)]
            if sub.empty:
                return sub

    if "wick_ratio" in sub.columns and (is_sfp_kind or is_div_kind or eff_p.get("min_wick_body_ratio") is not None):
        wr_s = pd_mod.to_numeric(sub["wick_ratio"], errors="coerce")
        if wr_s.notna().any() and (is_sfp_kind or is_div_kind or not pk):
            min_w = float(eff_p.get("min_wick_body_ratio") if eff_p.get("min_wick_body_ratio") is not None else 1.2)
            wg_s = pd_mod.to_numeric(sub["wick_range"], errors="coerce").fillna(0.0) if "wick_range" in sub.columns else 0.0
            sub = sub[wr_s.isna() | (wr_s >= min_w) | (wg_s >= 0.35)]
            if sub.empty:
                return sub

    if "div_valid" in sub.columns and (is_div_kind or sub["div_valid"].notna().any()):
        dv_mask = sub["div_valid"].isna() | sub["div_valid"].eq(True)
        sub = sub[dv_mask]
        if sub.empty:
            return sub

    if (
        not is_sfp_kind
        and not is_div_kind
        and pk not in ("ict_2022", "range_mean_reversion")
        and "mss_ratio" in sub.columns
        and eff_p.get("displacement_mult") is not None
    ):
        disp_v = float(eff_p["displacement_mult"])
        mss_s = pd_mod.to_numeric(sub["mss_ratio"], errors="coerce")
        pos_mask = mss_s >= 0
        if bool(pos_mask.any()):
            sub = sub[(~pos_mask) | (mss_s >= disp_v)]
            if sub.empty:
                return sub

    sort_cols = ["entry_time"]
    asc_flags = [True]
    if is_div_kind:
        if "rsi_diff_abs" in sub.columns:
            sort_cols.append("rsi_diff_abs")
            asc_flags.append(False)
        if "pivot_rank" in sub.columns:
            sort_cols.append("pivot_rank")
            asc_flags.append(True)
    elif is_sfp_kind:
        if "pool_score" in sub.columns:
            sort_cols.append("pool_score")
            asc_flags.append(False)
        if "priority" in sub.columns:
            sort_cols.append("priority")
            asc_flags.append(True)
        if "wick_abs" in sub.columns:
            sort_cols.append("wick_abs")
            asc_flags.append(False)
    sub = sub.sort_values(sort_cols, ascending=asc_flags)
    if pk in ("ote_confluence", "silver_bullet", "ict_2022") and "zone_id" in sub.columns:
        sub = sub.drop_duplicates("zone_id", keep="first")
    if pk == "silver_bullet" and "sb_window_id" in sub.columns:
        sub = sub.drop_duplicates("sb_window_id", keep="first")
    sub = sub.drop_duplicates("entry_time", keep="first")
    if sub.empty:
        return sub

    exit_col = "exit_flow" if "exit_flow" in sub.columns else ("exit_16" if "exit_16" in sub.columns else None)
    if exit_col is not None:
        et_utc = pd_mod.to_datetime(sub["entry_time"], utc=True, errors="coerce")
        ex_utc = pd_mod.to_datetime(sub[exit_col], utc=True, errors="coerce")
        far_future = pd_mod.Timestamp("2200-01-01", tz="UTC")
        busy_until = None
        keep_idx = []
        for row_idx, en_ts, ex_ts in zip(sub.index, et_utc, ex_utc):
            if pd_mod.isna(en_ts):
                continue
            if busy_until is not None and en_ts < busy_until:
                continue
            keep_idx.append(row_idx)
            busy_until = ex_ts if pd_mod.notna(ex_ts) else far_future
        sub = sub.loc[keep_idx]
    return sub


def _sanitize_monthly_flags(
    monthly: Any,
    *,
    ts: datetime,
    roster: dict[str, dict[str, Any]],
    entries: list[dict[str, Any]],
    changes: list[dict[str, Any]],
    ledger_rows: list[dict[str, Any]],
) -> list[str]:
    if not isinstance(monthly, dict):
        return []
    raw_flags = [str(f).strip() for f in (monthly.get("flags") or []) if str(f or "").strip()]
    if not raw_flags:
        return []
    monthly_ts = _parse_ts(monthly.get("generated_at_utc") or monthly.get("generated_at"))
    if monthly_ts is not None and monthly_ts < ts - timedelta(days=35):
        return []

    changed_flows_after: set[str] = set()
    if monthly_ts is not None:
        for fid_r, info_r in roster.items():
            chg_ts, _ = _latest_strategy_change_for_flow(
                fid_r,
                info_r.get("symbol"),
                entries,
                changes,
                ledger_rows,
            )
            if chg_ts is not None and chg_ts > monthly_ts:
                changed_flows_after.add(fid_r)
        if len(changed_flows_after) >= 3:
            return []

    trap_test_syms: set[str] = set()
    has_any_trap_test = False
    shield_map = monthly.get("antitrap_shield_by_symbol")
    if isinstance(shield_map, dict):
        for sym_k, sh_obj in shield_map.items():
            if not isinstance(sh_obj, dict):
                continue
            by_trap = sh_obj.get("by_trap")
            if isinstance(by_trap, dict):
                for tk, tv in by_trap.items():
                    if "TRAP_TEST" in str(tk or "").upper() and int(tv or 0) > 0:
                        has_any_trap_test = True
                        trap_test_syms.add(str(sym_k).strip().upper())

    clean: list[str] = []
    for fl in raw_flags:
        fl_up = fl.upper()
        if "TRAP_TEST" in fl_up:
            continue
        if has_any_trap_test and "SHIELD_OVERFILTER" in fl_up:
            if not trap_test_syms or any(sym_u in fl_up for sym_u in trap_test_syms):
                continue
        if changed_flows_after:
            stale_flow_hit = False
            for chg_fid in changed_flows_after:
                if f"[{chg_fid}]" in fl_up or f" {chg_fid} " in f" {fl_up} " or f" {chg_fid}:" in f" {fl_up}":
                    stale_flow_hit = True
                    break
            if stale_flow_hit:
                continue
        clean.append(_clip(fl, 160))
        if len(clean) >= 3:
            break
    return clean


def _load_dataset_analytics(
    paths: BusPaths,
    roster: dict[str, dict[str, Any]],
    *,
    current_configs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    if not paths.datasets.exists() or not paths.datasets.is_dir():
        return {}
    try:
        import pandas as pd
    except Exception:
        pd = None
    sym_metas: dict[str, dict[str, Any]] = {}
    for sym_p in paths.datasets.glob("*_meta.json"):
        if sym_p.name.startswith("FLOW_"):
            continue
        try:
            m_obj = json.loads(sym_p.read_text(encoding="utf-8"))
            if isinstance(m_obj, dict) and m_obj.get("symbol"):
                sym_metas[str(m_obj["symbol"]).strip().upper()] = m_obj
        except Exception:
            continue

    per_flow: dict[str, dict[str, Any]] = {}
    entries_by_sym: dict[str, dict[str, list[tuple[int, str]]]] = {}

    for fid, info in roster.items():
        meta_p = paths.datasets / f"FLOW_{fid}_meta.json"
        sig_p = paths.datasets / f"FLOW_{fid}_signals.parquet"
        sym_u = str(info.get("symbol") or "").strip().upper()
        slot: dict[str, Any] = {}
        live_p: dict[str, Any] = {}
        f_meta: dict[str, Any] = {}
        if meta_p.exists():
            try:
                loaded_meta = json.loads(meta_p.read_text(encoding="utf-8"))
                if isinstance(loaded_meta, dict):
                    f_meta = loaded_meta
                    live_p = f_meta.get("live_params") if isinstance(f_meta.get("live_params"), dict) else {}
                    funnel: dict[str, Any] = {
                        "bars": _num(f_meta.get("bars_trigger_window"), 0),
                        "candidates": _num(f_meta.get("rows"), 0),
                    }
                    s_meta = sym_metas.get(sym_u)
                    sl_key = str(live_p.get("swing_left") or "")
                    is_l1_flow = str(f_meta.get("poi_kind") or "") == "smc_poi_stack" or "smc_poi_stack" in str(info.get("role") or "")
                    if not is_l1_flow and sym_u:
                        try:
                            from app.configs import core_slot_flow_id

                            is_l1_flow = core_slot_flow_id(sym_u, 1).upper() == fid
                        except Exception:
                            is_l1_flow = False
                    if isinstance(s_meta, dict) and is_l1_flow:
                        l1_f = (s_meta.get("l1_funnel") or {}).get(sl_key)
                        if isinstance(l1_f, dict):
                            funnel["zones"] = _num(l1_f.get("zones_total"), 0)
                            funnel["retested"] = _num(l1_f.get("zones_retested"), 0)
                            funnel["triggered"] = _num(l1_f.get("zones_triggered"), 0)
                            at_f = l1_f.get("antitrap")
                            if isinstance(at_f, dict) and at_f.get("blocked"):
                                funnel["antitrap_blocked"] = _num(at_f.get("blocked"), 0)
                                funnel["antitrap_saved_r"] = _num(at_f.get("net_r_saved"), 2)
                    slot["funnel"] = {k: v for k, v in funnel.items() if v is not None}
            except Exception:
                pass

        if pd is not None and sig_p.exists():
            try:
                df = pd.read_parquet(sig_p)
                if not df.empty and "entry_time" in df.columns:
                    eff_p = {**live_p, **((current_configs or {}).get(fid) or {})}
                    pk_cur = str(eff_p.get("poi_kind") or (f_meta.get("poi_kind") if isinstance(f_meta, dict) else "") or "")
                    if not pk_cur and "poi_kind" in df.columns and not df["poi_kind"].dropna().empty:
                        pk_cur = str(df["poi_kind"].dropna().iloc[0])
                    sub = _filter_flow_dataset_signals_bus(df, eff_p, sym_u, pk_cur, pd)
                    r_col = "r_flow" if "r_flow" in sub.columns else ("r_16" if "r_16" in sub.columns else None)
                    out_col = "out_flow" if "out_flow" in sub.columns else ("out_16" if "out_16" in sub.columns else None)
                    if not sub.empty and r_col and "session" in sub.columns:
                        sub_ses = sub[sub[out_col] != "OPEN"] if out_col else sub
                        by_ses: dict[str, dict[str, Any]] = {}
                        for ses_name, grp in sub_ses.groupby("session"):
                            r_vals = pd.to_numeric(grp[r_col], errors="coerce").dropna()
                            r_vals = r_vals[r_vals.map(math.isfinite)]
                            if len(r_vals) > 0:
                                by_ses[str(ses_name)] = {
                                    "n": int(len(r_vals)),
                                    "exp": round(float(r_vals.mean()), 2),
                                    "sum_r": round(float(r_vals.sum()), 2),
                                }
                        if by_ses:
                            slot["by_session"] = by_ses
                    if not sub.empty and sym_u and "side" in sub.columns:
                        ts_series = pd.to_datetime(sub["entry_time"], utc=True, errors="coerce")
                        ev_list = [
                            (int(t_val.timestamp() * 1000), str(sd).strip().lower())
                            for t_val, sd in zip(ts_series, sub["side"])
                            if pd.notna(t_val)
                        ]
                        if ev_list:
                            entries_by_sym.setdefault(sym_u, {})[fid] = ev_list
            except Exception:
                pass
        if slot:
            per_flow[fid] = slot

    tol_ms = 1_800_000
    for _sym, flow_events in entries_by_sym.items():
        if len(flow_events) < 2:
            continue
        sorted_by_flow_side: dict[str, dict[str, list[int]]] = {}
        for p_fid, p_list in flow_events.items():
            by_sd: dict[str, list[int]] = {}
            for p_ms, p_sd in p_list:
                by_sd.setdefault(p_sd, []).append(p_ms)
            for sd_k in by_sd:
                by_sd[sd_k].sort()
            sorted_by_flow_side[p_fid] = by_sd

        for fid, my_list in flow_events.items():
            if not my_list:
                continue
            shared_any = 0
            peer_counts: dict[str, int] = {}
            for t_ms, sd in my_list:
                hit_this = False
                lo_ms = t_ms - tol_ms
                hi_ms = t_ms + tol_ms
                for peer_fid, peer_sides in sorted_by_flow_side.items():
                    if peer_fid == fid:
                        continue
                    peer_times = peer_sides.get(sd)
                    if not peer_times:
                        continue
                    pos = bisect.bisect_left(peer_times, lo_ms)
                    if pos < len(peer_times) and peer_times[pos] <= hi_ms:
                        peer_counts[peer_fid] = peer_counts.get(peer_fid, 0) + 1
                        hit_this = True
                if hit_this:
                    shared_any += 1
            if shared_any > 0:
                top_peers = [
                    {"flow": pf, "n": cnt}
                    for pf, cnt in sorted(peer_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:3]
                ]
                per_flow.setdefault(fid, {})["co_entry_overlap"] = {
                    "pct": round(100.0 * shared_any / len(my_list), 1),
                    "shared_n": shared_any,
                    "peers": top_peers,
                }
    return per_flow


def _load_gate_counterfactuals(
    paths: BusPaths,
    now: datetime,
    *,
    roster: dict[str, dict[str, Any]] | None = None,
    current_configs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    if not paths.live_journal.exists() or not paths.live_journal.is_file():
        return {}
    cutoff = now - timedelta(days=14)
    legacy_flow_map = {"L8": "X6", "L9": "X7", "L10": "X8", "U1": "O1", "U2": "O2"}

    def _resolve_flow_trig_tf(fid_k: str) -> str:
        c_cfg = (current_configs or {}).get(fid_k)
        if isinstance(c_cfg, dict) and c_cfg.get("trigger_tf"):
            return str(c_cfg["trigger_tf"]).strip()
        r_inf = (roster or {}).get(fid_k)
        if isinstance(r_inf, dict):
            tfs_s = str(r_inf.get("tfs") or "").strip()
            if "/" in tfs_s:
                return tfs_s.split("/", 1)[0].strip()
        m_p = paths.datasets / f"FLOW_{fid_k}_meta.json"
        if m_p.is_file():
            try:
                m_o = json.loads(m_p.read_text(encoding="utf-8"))
                lp_o = m_o.get("live_params") if isinstance(m_o, dict) else None
                if isinstance(lp_o, dict) and lp_o.get("trigger_tf"):
                    return str(lp_o["trigger_tf"]).strip()
            except Exception:
                pass
        return "15min"

    flow_tf_cache: dict[str, str] = {}
    seen_block_keys: set[tuple[str, str, str, str]] = set()
    raw_blocks: list[dict[str, Any]] = []
    try:
        with paths.live_journal.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if '"blocked"' not in line or "TRAP_TEST" in line.upper():
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(ev, dict) or ev.get("event") != "blocked":
                    continue
                if str(ev.get("trap_code") or "").strip().upper() == "TRAP_TEST":
                    continue
                if "TRAP_TEST" in str(ev.get("reason") or "").upper():
                    continue
                ts = _parse_ts(ev.get("logged_at"))
                if ts is None or ts < cutoff:
                    continue
                fid_raw = str(ev.get("flow") or "").strip().upper()
                fid = legacy_flow_map.get(fid_raw, fid_raw)
                gate = str(ev.get("gate") or "").strip()
                if not fid or not gate:
                    continue
                if fid not in flow_tf_cache:
                    flow_tf_cache[fid] = _resolve_flow_trig_tf(fid)
                trig_tf_str = flow_tf_cache[fid]
                trig_sec = max(60, _tf_minutes_bus(trig_tf_str) * 60)
                side_k = str(ev.get("side") or "").strip().lower()
                explicit_bt = _parse_ts(ev.get("bar_time")) if ev.get("bar_time") else None
                if explicit_bt is not None:
                    bar_dedupe_k = f"bar:{int(round(explicit_bt.timestamp()))}"
                else:
                    bar_dedupe_k = f"bar:{(int(ts.timestamp()) // trig_sec) * trig_sec}"
                dedupe_tuple = (fid, gate, side_k, bar_dedupe_k)
                if dedupe_tuple in seen_block_keys:
                    continue
                seen_block_keys.add(dedupe_tuple)
                raw_blocks.append({**ev, "flow": fid, "_trig_tf": trig_tf_str, "_explicit_bt": explicit_bt, "_log_ts": ts})
    except OSError:
        return {}
    if not raw_blocks:
        return {}

    try:
        import numpy as np
        import pandas as pd
    except Exception:
        np = None
        pd = None
    ohlcv_cache: dict[tuple[str, str], tuple[Any, Any, Any, int] | None] = {}

    def _load_single_tf(su: str, tf_name: str) -> tuple[Any, Any, Any, int] | None:
        if pd is None or np is None:
            return None
        ck = (su, tf_name)
        if ck in ohlcv_cache:
            return ohlcv_cache[ck]
        tf_ms = _tf_minutes_bus(tf_name) * 60_000
        cand_paths = (
            paths.root / "data" / "ohlcv" / tf_name / su / "data.parquet",
            paths.root / "data" / "tuning" / "ohlcv" / tf_name / su / "data.parquet",
        )
        p = next((cp for cp in cand_paths if cp.exists()), None)
        if p is None:
            ohlcv_cache[ck] = None
            return None
        try:
            df = pd.read_parquet(p)
            t_col = "datetime" if "datetime" in df.columns else ("time" if "time" in df.columns else None)
            if t_col is None or "high" not in df.columns or "low" not in df.columns:
                ohlcv_cache[ck] = None
                return None
            dt_s = pd.to_datetime(df[t_col], utc=True, errors="coerce")
            hi_s = pd.to_numeric(df["high"], errors="coerce")
            lo_s = pd.to_numeric(df["low"], errors="coerce")
            valid = dt_s.notna() & hi_s.notna() & lo_s.notna()
            if not bool(valid.any()):
                ohlcv_cache[ck] = None
                return None
            t_ms = (dt_s[valid].dt.as_unit("ns").astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
            hi_arr = hi_s[valid].to_numpy(dtype=np.float64)
            lo_arr = lo_s[valid].to_numpy(dtype=np.float64)
            order = np.argsort(t_ms, kind="mergesort")
            cached_arrays = (t_ms[order], hi_arr[order], lo_arr[order], tf_ms)
            ohlcv_cache[ck] = cached_arrays
            return cached_arrays
        except Exception:
            ohlcv_cache[ck] = None
            return None

    def _get_ohlcv_for_flow(sym: str, preferred_tf: str) -> tuple[Any, Any, Any, int] | None:
        su = sym.strip().upper()
        tried: set[str] = set()
        for tf_cand in (preferred_tf, "5min", "15min"):
            tf_c = str(tf_cand or "").strip()
            if not tf_c or tf_c in tried:
                continue
            tried.add(tf_c)
            res_tf = _load_single_tf(su, tf_c)
            if res_tf is not None:
                return res_tf
        return None

    stats: dict[tuple[str, str], dict[str, int]] = {}
    for ev in raw_blocks:
        fid = str(ev.get("flow") or "").strip().upper()
        gate = str(ev.get("gate") or "").strip()
        slot = stats.setdefault((fid, gate), {"n": 0, "eval_n": 0, "saved_sl": 0, "clipped_win": 0})
        slot["n"] += 1
        side = str(ev.get("side") or "").strip().lower()
        sym = str(ev.get("symbol") or "").strip()
        explicit_bt = ev.get("_explicit_bt")
        log_ts = ev.get("_log_ts")
        bar_ts = explicit_bt or log_ts
        if side not in ("buy", "sell") or not sym or bar_ts is None:
            continue
        try:
            entry_px = float(ev["entry"]) if ev.get("entry") is not None else None
        except (TypeError, ValueError):
            entry_px = None
        stop_px: float | None = None
        if ev.get("stop") is not None:
            try:
                stop_px = float(ev["stop"])
            except (TypeError, ValueError):
                stop_px = None
        elif entry_px is not None and ev.get("sl_dist") is not None:
            try:
                sld = float(ev["sl_dist"])
                if math.isfinite(sld) and sld > 0:
                    stop_px = (entry_px - sld) if side == "buy" else (entry_px + sld)
            except (TypeError, ValueError):
                stop_px = None
        elif entry_px is not None and ev.get("zone_low") is not None and ev.get("zone_high") is not None:
            try:
                zl = float(ev["zone_low"])
                zh = float(ev["zone_high"])
                stop_px = zl if side == "buy" else zh
            except (TypeError, ValueError):
                stop_px = None
        if entry_px is None or stop_px is None or not (math.isfinite(entry_px) and math.isfinite(stop_px)):
            continue
        risk = (entry_px - stop_px) if side == "buy" else (stop_px - entry_px)
        if not math.isfinite(risk) or risk <= 1e-9:
            continue
        trig_tf_str = str(ev.get("_trig_tf") or "15min")
        trig_tf_ms = _tf_minutes_bus(trig_tf_str) * 60_000
        arr_ohlc = _get_ohlcv_for_flow(sym, trig_tf_str)
        if arr_ohlc is None or np is None:
            continue
        t_ms_arr, hi_arr, lo_arr, loaded_tf_ms = arr_ohlc
        if explicit_bt is not None:
            signal_close_ms = int(round(explicit_bt.timestamp() * 1000.0)) + trig_tf_ms
        else:
            signal_close_ms = int(round(bar_ts.timestamp() * 1000.0))
        end_ms = signal_close_ms + 12 * 3_600_000
        bar_close_ms_arr = t_ms_arr + loaded_tf_ms
        i0 = int(np.searchsorted(bar_close_ms_arr, signal_close_ms, side="right"))
        i1 = int(np.searchsorted(t_ms_arr, end_ms, side="right"))
        if i0 >= i1:
            continue
        slot["eval_n"] += 1
        tp_px = (entry_px + 1.5 * risk) if side == "buy" else (entry_px - 1.5 * risk)
        outcome: str | None = None
        is_buy = side == "buy"
        for k_idx in range(i0, i1):
            hi = float(hi_arr[k_idx])
            lo = float(lo_arr[k_idx])
            if not (math.isfinite(hi) and math.isfinite(lo)):
                continue
            sl_hit = (lo <= stop_px) if is_buy else (hi >= stop_px)
            tp_hit = (hi >= tp_px) if is_buy else (lo <= tp_px)
            if sl_hit:
                outcome = "SL"
                break
            if tp_hit:
                outcome = "WIN"
                break
        if outcome == "SL":
            slot["saved_sl"] += 1
        elif outcome == "WIN":
            slot["clipped_win"] += 1

    per_flow_out: dict[str, list[dict[str, Any]]] = {}
    for (fid, gate), st in stats.items():
        item: dict[str, Any] = {"gate": gate, "n": st["n"]}
        if st["eval_n"] > 0:
            item["eval_n"] = st["eval_n"]
            item["saved_sl"] = st["saved_sl"]
            item["clipped_win"] = st["clipped_win"]
            item["net_saved_r"] = round(st["saved_sl"] * 1.0 - st["clipped_win"] * 1.5, 2)
        per_flow_out.setdefault(fid, []).append(item)
    for fid in per_flow_out:
        per_flow_out[fid].sort(key=lambda r: (-int(r["n"]), str(r["gate"])))
        per_flow_out[fid] = per_flow_out[fid][:4]
    return per_flow_out


def _read_closed_trade_outcomes_readonly(
    data_dir: Path,
    *,
    min_closed_msc: int | None = None,
    position_ids: set[str] | None = None,
) -> dict[str, dict[str, Any]]:
    if not data_dir.exists() or not data_dir.is_dir():
        return {}
    wanted_ids: list[str] | None = None
    if position_ids is not None:
        wanted_ids = sorted({str(p).strip() for p in position_ids if str(p).strip()})
        if not wanted_ids:
            return {}
    outcomes: dict[str, dict[str, Any]] = {}
    boss_db = data_dir / "boss_paper.db"
    db_files = ([boss_db] if boss_db.exists() else []) + sorted(data_dir.glob("*.sqlite3"))
    for db_p in db_files:
        if not db_p.is_file():
            continue
        conn: sqlite3.Connection | None = None
        try:
            uri = sqlite_readonly_uri(db_p)
            conn = sqlite3.connect(uri, uri=True, timeout=1.5)
            conn.row_factory = sqlite3.Row
            tbls = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "closed_trades" not in tbls:
                continue
            owners_map: dict[str, str] = {}
            for owner_tbl in ("paper_position_owners", "paper_position_origins", "position_origins"):
                if owner_tbl not in tbls:
                    continue
                o_cols = {str(r[1]) for r in conn.execute(f"PRAGMA table_info({owner_tbl})").fetchall()}
                if {"position_id", "origin"}.issubset(o_cols):
                    for orow in conn.execute(f"SELECT position_id, origin FROM {owner_tbl}").fetchall():
                        opid = str(orow["position_id"] or "").strip()
                        oorig = str(orow["origin"] or "").strip().lower()
                        if opid and oorig and opid not in owners_map:
                            owners_map[opid] = oorig
            init_risks: dict[str, float] = {}
            if "paper_position_lifecycle" in tbls:
                lc_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(paper_position_lifecycle)").fetchall()}
                if {"position_id", "initial_risk"}.issubset(lc_cols):
                    for lrow in conn.execute("SELECT position_id, initial_risk FROM paper_position_lifecycle").fetchall():
                        lpid = str(lrow["position_id"] or "").strip()
                        if lpid and lrow["initial_risk"] is not None:
                            try:
                                ir_val = float(lrow["initial_risk"])
                                if math.isfinite(ir_val) and ir_val > 1e-9:
                                    init_risks[lpid] = ir_val
                            except (TypeError, ValueError):
                                pass
            from app.configs import get_risk_profile
            from app.smc_risk import classify_close_outcome

            cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(closed_trades)").fetchall()}
            sel_cols = [
                c
                for c in (
                    "position_id",
                    "symbol",
                    "realized_pnl",
                    "reason",
                    "outcome",
                    "r_mult",
                    "entry_price",
                    "stop_loss",
                    "exit_price",
                    "side",
                    "origin",
                )
                if c in cols
            ]
            if "position_id" not in sel_cols:
                continue
            if wanted_ids is not None:
                rows = []
                for i in range(0, len(wanted_ids), 500):
                    chunk = wanted_ids[i : i + 500]
                    ph = ", ".join("?" for _ in chunk)
                    if min_closed_msc is not None and "closed_at_msc" in cols:
                        rows.extend(
                            conn.execute(
                                f"SELECT {', '.join(sel_cols)} FROM closed_trades WHERE position_id IN ({ph}) AND closed_at_msc >= ?",
                                (*chunk, int(min_closed_msc)),
                            ).fetchall()
                        )
                    else:
                        rows.extend(
                            conn.execute(
                                f"SELECT {', '.join(sel_cols)} FROM closed_trades WHERE position_id IN ({ph})",
                                tuple(chunk),
                            ).fetchall()
                        )
            elif min_closed_msc is not None and "closed_at_msc" in cols:
                rows = conn.execute(
                    f"SELECT {', '.join(sel_cols)} FROM closed_trades WHERE closed_at_msc >= ?",
                    (int(min_closed_msc),),
                ).fetchall()
            else:
                rows = conn.execute(f"SELECT {', '.join(sel_cols)} FROM closed_trades").fetchall()
            for r in rows:
                pid = str(r["position_id"] or "").strip()
                if not pid:
                    continue
                rk = set(r.keys())
                orig_val = (str(r["origin"] or "").strip().lower() if "origin" in rk else "") or owners_map.get(pid, "")
                if orig_val == "manual":
                    continue
                sym = str(r["symbol"] or "").strip() if ("symbol" in rk and r["symbol"] is not None) else ""
                reason_str = str(r["reason"] or "").strip() if ("reason" in rk and r["reason"] is not None) else ""
                raw_outcome_up = str(r["outcome"] or "").strip().upper() if ("outcome" in rk and r["outcome"] is not None) else ""
                pnl = 0.0
                if "realized_pnl" in rk and r["realized_pnl"] is not None:
                    try:
                        cand_pnl = float(r["realized_pnl"])
                        if math.isfinite(cand_pnl):
                            pnl = cand_pnl
                    except (TypeError, ValueError):
                        pnl = 0.0
                r_est: float | None = None
                if "r_mult" in rk and r["r_mult"] is not None:
                    try:
                        cand_r = float(r["r_mult"])
                        if math.isfinite(cand_r):
                            r_est = cand_r
                    except (TypeError, ValueError):
                        r_est = None
                ep: float | None = None
                xp: float | None = None
                sp: float | None = None
                sd = str(r["side"] or "").strip().lower() if ("side" in rk and r["side"] is not None) else ""
                if "entry_price" in rk and r["entry_price"] is not None:
                    try:
                        cand_ep = float(r["entry_price"])
                        if math.isfinite(cand_ep):
                            ep = cand_ep
                    except (TypeError, ValueError):
                        ep = None
                if "exit_price" in rk and r["exit_price"] is not None:
                    try:
                        cand_xp = float(r["exit_price"])
                        if math.isfinite(cand_xp):
                            xp = cand_xp
                    except (TypeError, ValueError):
                        xp = None
                if "stop_loss" in rk and r["stop_loss"] is not None:
                    try:
                        cand_sp = float(r["stop_loss"])
                        if math.isfinite(cand_sp):
                            sp = cand_sp
                    except (TypeError, ValueError):
                        sp = None

                has_auth_ir = pid in init_risks and init_risks[pid] > 1e-9
                is_be_sem = raw_outcome_up in ("BE", "BREAK_EVEN")
                if not has_auth_ir and not is_be_sem:
                    try:
                        sem = classify_close_outcome(
                            reason_str or "stop_loss",
                            Decimal(str(round(pnl, 6))),
                            side=sd,
                            entry_price=ep,
                            stop_loss=sp,
                            symbol=sym,
                        )
                        if sem == "break_even":
                            is_be_sem = True
                    except Exception:
                        pass

                if is_be_sem and not has_auth_ir and r_est is None:
                    outcomes[pid] = {
                        "pnl": pnl,
                        "r_mult": 0.0,
                        "win": False,
                        "loss": False,
                        "db": db_p.name,
                    }
                    continue

                if r_est is None and ep is not None and xp is not None and sd in ("buy", "sell"):
                    risk_px = init_risks.get(pid, 0.0)
                    if risk_px <= 1e-9 and sp is not None:
                        cand_risk = (ep - sp) if sd == "buy" else (sp - ep)
                        min_floor = 1e-9
                        if sym:
                            try:
                                min_floor = max(1e-9, float(get_risk_profile(sym).abs_min_dist))
                            except Exception:
                                min_floor = 1e-9
                        if cand_risk >= min_floor:
                            risk_px = cand_risk
                    if risk_px > 1e-9:
                        move_px = (xp - ep) if sd == "buy" else (ep - xp)
                        r_est = round(move_px / risk_px, 3)
                if r_est is None or not math.isfinite(r_est):
                    r_est = 0.0 if is_be_sem else (1.0 if pnl > 0 else (-1.0 if pnl < 0 else 0.0))
                outcomes[pid] = {
                    "pnl": pnl,
                    "r_mult": r_est,
                    "win": False if is_be_sem else (pnl > 0.05 or r_est > 0.15),
                    "loss": False if is_be_sem else (pnl < -0.05 or r_est <= -0.5),
                    "db": db_p.name,
                }
        except sqlite3.Error:
            continue
        finally:
            if conn is not None:
                conn.close()
    return outcomes


def _load_boss_scorecard(
    paths: BusPaths,
    now: datetime,
    *,
    days: int = 30,
) -> dict[str, Any]:
    if not paths.boss_reviews.exists() or not paths.boss_reviews.is_file():
        return {"global": None, "by_flow": {}, "items": []}
    cutoff = now - timedelta(days=days)
    reviews: list[dict[str, Any]] = []
    errors_cnt = 0
    try:
        with paths.boss_reviews.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(obj, dict):
                    continue
                ts = _parse_ts(obj.get("reviewed_at"))
                if ts is not None and ts < cutoff:
                    continue
                if obj.get("status") != "ok":
                    errors_cnt += 1
                    continue
                rev = obj.get("review") if isinstance(obj.get("review"), dict) else {}
                if "MISSING_INPUT_JSON_FROM_STDIN" in (rev.get("gate_failures") or []):
                    errors_cnt += 1
                    continue
                reviews.append(obj)
    except OSError:
        return {"global": None, "by_flow": {}, "items": []}

    if not reviews and errors_cnt == 0:
        return {"global": None, "by_flow": {}, "items": []}

    wanted_pos_ids: set[str] = set()
    for obj in reviews:
        sig_id = str(obj.get("signal_id") or "").strip()
        if not sig_id.upper().startswith(("WATCH:", "MANUAL:", "REPLAY:", "PIT:")) and ":" in sig_id:
            cand_pid = sig_id.split(":", 1)[1].strip()
            if cand_pid:
                wanted_pos_ids.add(cand_pid)
    outcomes = _read_closed_trade_outcomes_readonly(paths.root / "data", position_ids=wanted_pos_ids)
    enter_cnt = 0
    wait_cnt = 0
    no_cnt = 0
    watch_plan_cnt = 0
    veto_matched = 0
    saved_sl = 0
    missed_win = 0
    net_saved_r = 0.0
    scores_list: list[float] = []
    sub_totals: dict[str, list[float]] = {
        "structure": [],
        "location": [],
        "momentum": [],
        "psychology": [],
        "risk": [],
    }
    missing_counts: dict[str, int] = {}
    by_flow: dict[str, dict[str, Any]] = {}
    items: list[dict[str, Any]] = []

    for obj in reviews:
        raw_fid = str(obj.get("origin_flow_id") or obj.get("flow_id") or "").strip().upper()
        while raw_fid:
            if raw_fid.startswith("WATCH(") and raw_fid.endswith(")"):
                raw_fid = raw_fid[6:-1].strip()
            elif raw_fid.startswith("MANUAL(") and raw_fid.endswith(")"):
                raw_fid = raw_fid[7:-1].strip()
            elif raw_fid.startswith(("REPLAY:", "PIT:", "WATCH:", "MANUAL:")):
                raw_fid = raw_fid.split(":", 1)[1].strip()
            else:
                break
        fid = raw_fid
        sig_id = str(obj.get("signal_id") or "").strip()
        sig_up = sig_id.upper()
        if sig_up.startswith(("WATCH:", "MANUAL:", "REPLAY:", "PIT:")):
            pos_id = ""
        else:
            pos_id = sig_id.split(":", 1)[1].strip() if ":" in sig_id else ""
        rev = obj.get("review") if isinstance(obj.get("review"), dict) else {}
        dec = str(rev.get("decision") or "").strip().upper()
        score = _num(rev.get("total_score"), 0)
        if score is not None:
            scores_list.append(float(score))
        if obj.get("watch_plan") or isinstance(rev.get("watch_plan"), dict):
            watch_plan_cnt += 1
        sc_obj = rev.get("scores")
        if isinstance(sc_obj, dict):
            for gk in sub_totals:
                g_val = sc_obj.get(gk)
                if isinstance(g_val, dict) and isinstance(g_val.get("subtotal"), (int, float)):
                    sub_totals[gk].append(float(g_val["subtotal"]))
        for m_k in rev.get("missing_data") or []:
            mk_str = str(m_k)
            missing_counts[mk_str] = missing_counts.get(mk_str, 0) + 1
        if dec == "ENTER_NOW":
            enter_cnt += 1
        elif dec == "WAIT_SETUP":
            wait_cnt += 1
        else:
            no_cnt += 1

        f_slot = by_flow.setdefault(
            fid,
            {"reviews": 0, "enter": 0, "veto_matched": 0, "saved_sl": 0, "missed_win": 0, "net_saved_r": 0.0},
        )
        f_slot["reviews"] += 1
        if dec == "ENTER_NOW":
            f_slot["enter"] += 1

        parent_out = outcomes.get(pos_id) if pos_id else None
        parent_r = parent_out["r_mult"] if parent_out is not None else None
        if dec in ("NO_SETUP", "WAIT_SETUP") and parent_out is not None:
            veto_matched += 1
            f_slot["veto_matched"] += 1
            r_v = float(parent_out["r_mult"])
            net_saved_r += -r_v
            f_slot["net_saved_r"] = round(float(f_slot["net_saved_r"]) - r_v, 2)
            if parent_out["loss"]:
                saved_sl += 1
                f_slot["saved_sl"] += 1
            elif parent_out["win"]:
                missed_win += 1
                f_slot["missed_win"] += 1

        items.append(
            {
                "at": str(obj.get("reviewed_at") or "")[:16],
                "flow": fid,
                "signal_id": sig_id,
                "decision": dec,
                "score": score,
                "parent_r": parent_r,
                "reason": _clip(rev.get("strongest_reason_against"), 140),
            }
        )

    global_summary = {
        "reviews_30d": len(reviews),
        "errors_30d": errors_cnt,
        "enter_now": enter_cnt,
        "wait_setup": wait_cnt,
        "no_setup": no_cnt,
        "watch_plans_30d": watch_plan_cnt,
        "avg_score": round(sum(scores_list) / len(scores_list), 1) if scores_list else 0.0,
        "max_score": round(max(scores_list), 1) if scores_list else 0.0,
        "subscore_avg": {
            gk: round(sum(g_vals) / len(g_vals), 2) if g_vals else 0.0
            for gk, g_vals in sub_totals.items()
        },
        "missing_data_top": dict(sorted(missing_counts.items(), key=lambda kv: -kv[1])[:5]),
        "veto_matched_n": veto_matched,
        "veto_saved_sl": saved_sl,
        "veto_missed_win": missed_win,
        "veto_net_saved_r": round(net_saved_r, 2),
    }
    return {"global": global_summary, "by_flow": by_flow, "items": items[-30:]}


def _extract_cli_flag_value(raw_cli: Any, flag: str) -> str | None:
    if isinstance(raw_cli, list):
        tokens = [str(x).strip() for x in raw_cli if str(x).strip()]
        for i, tok in enumerate(tokens):
            if tok == flag and i + 1 < len(tokens) and not tokens[i + 1].startswith("-"):
                return tokens[i + 1]
            if tok.startswith(f"{flag}="):
                return tok.split("=", 1)[1].strip()
        return None
    cli_txt = str(raw_cli or "")
    if f"{flag}=" in cli_txt:
        return cli_txt.split(f"{flag}=", 1)[1].strip().split(" ", 1)[0]
    if f"{flag} " in cli_txt:
        return cli_txt.split(f"{flag} ", 1)[1].strip().split(" ", 1)[0]
    return None


def _cli_has_switch(raw_cli: Any, switch: str) -> bool:
    if isinstance(raw_cli, list):
        return any(str(x).strip() == switch for x in raw_cli)
    tokens = str(raw_cli or "").split()
    return switch in tokens


def index_manifests(root: Path | None = None, *, limit: int = 60, write: bool = True) -> dict[str, Any]:
    paths = BusPaths(root)
    search_dirs = [
        paths.root / "data" / "backtest_runs",
        paths.root / "scratch" / "parity_audits",
    ]
    dated_candidates: list[tuple[float, Path]] = []
    for d in search_dirs:
        if d.exists() and d.is_dir():
            for p in d.glob("run_*.json"):
                try:
                    st = p.stat()
                except OSError:
                    continue
                if stat.S_ISREG(st.st_mode):
                    dated_candidates.append((st.st_mtime, p))
    dated_candidates.sort(key=lambda item: item[0], reverse=True)
    rows: list[dict[str, Any]] = []
    seen_paths: set[str] = set()
    for p_mtime, p in dated_candidates[: max(1, int(limit))]:
        rel_p = paths.rel(p)
        if rel_p in seen_paths:
            continue
        seen_paths.add(rel_p)
        try:
            payload = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(payload, dict) or not payload.get("run_id"):
            continue
        eff_cfg = payload.get("effective_config") if isinstance(payload.get("effective_config"), dict) else {}
        flow_snaps = eff_cfg.get("flows") if isinstance(eff_cfg.get("flows"), dict) else {}
        cfg_snap = payload.get("config_snapshot") if isinstance(payload.get("config_snapshot"), dict) else {}
        exp_snaps = cfg_snap.get("experimental_flows") if isinstance(cfg_snap.get("experimental_flows"), dict) else {}
        sym_snaps = cfg_snap.get("symbols") if isinstance(cfg_snap.get("symbols"), dict) else {}
        flows_cov = sorted(str(k).upper() for k in (exp_snaps or flow_snaps).keys())
        if not flows_cov and isinstance(payload.get("flows"), list):
            flows_cov = sorted(str(x).upper() for x in payload["flows"] if str(x).strip())
        raw_cli = payload.get("cli_args")
        tail_f = _extract_cli_flag_value(raw_cli, "--flows")
        has_cli_flows = False
        if tail_f:
            cli_flows = sorted({f.strip().upper() for f in tail_f.split(",") if f.strip()})
            if cli_flows:
                flows_cov = cli_flows
                has_cli_flows = True
        merged_syms: dict[str, str] = {}
        for s_k in sym_snaps.keys():
            s_txt = str(s_k).strip()
            if s_txt:
                merged_syms.setdefault(s_txt.upper(), s_txt)
        for snap_src in (exp_snaps, flow_snaps):
            for v in snap_src.values():
                if isinstance(v, dict) and v.get("symbol"):
                    s_txt = str(v["symbol"]).strip()
                    if s_txt:
                        merged_syms.setdefault(s_txt.upper(), s_txt)
        syms_cov = sorted(merged_syms.values())
        tail_s = _extract_cli_flag_value(raw_cli, "--symbols")
        if tail_s:
            cli_syms = sorted({s.strip() for s in tail_s.split(",") if s.strip()})
            if cli_syms:
                syms_cov = cli_syms
        eff_hash = str(eff_cfg.get("config_hash") or "")
        rows.append(
            {
                "run_id": payload.get("run_id"),
                "path": rel_p,
                "generated_at_utc": payload.get("generated_at_utc"),
                "start_utc": payload.get("start_utc"),
                "end_utc": payload.get("end_utc"),
                "config_sha256": payload.get("config_sha256"),
                "effective_config_hash": eff_hash or None,
                "flows": flows_cov,
                "symbols": syms_cov,
                "restricted_flows": has_cli_flows,
                "full": _cli_has_switch(raw_cli, "--full") or bool(payload.get("full")),
                "seed_carry_from_db": _cli_has_switch(raw_cli, "--seed-carry-from-db") or bool(payload.get("seed_carry_from_db")),
                "trade_count": len(payload.get("trades") or []),
                "mtime_utc": _iso(datetime.fromtimestamp(p_mtime, tz=timezone.utc)),
            }
        )
    out = {"schema": MANIFESTS_SCHEMA, "updated_at_utc": _iso(_utc_now()), "manifests": rows}
    if write and paths.bus.exists():
        _write_json_atomic(paths.manifests_index, out)
    return out


def find_cached_manifest(
    root: Path | None = None,
    *,
    config_sha256: str | None = None,
    flows: set[str] | list[str] | None = None,
    symbols: set[str] | list[str] | None = None,
    start_utc: str | None = None,
    end_utc: str | None = None,
    full: bool | None = None,
    seed_carry_from_db: bool | None = None,
    require_unrestricted_when_no_filter: bool = False,
    max_age_hours: float = 24.0,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    paths = BusPaths(root)
    ref = now or _utc_now()
    idx = index_manifests(root, write=False)
    want_flows = {str(f).strip().upper() for f in (flows or []) if str(f).strip()}
    want_syms = {str(s).strip().upper() for s in (symbols or []) if str(s).strip()}
    want_start = _parse_ts(start_utc) if start_utc else None
    want_end = _parse_ts(end_utc) if end_utc else None
    if not math.isfinite(float(max_age_hours)):
        raise BusError(f"max_age_hours phải là số hữu hạn (nhận {max_age_hours!r}).")
    for row in idx.get("manifests") or []:
        p = (paths.root / str(row.get("path") or "")).resolve()
        if not p.exists():
            continue
        gen_ts = _parse_ts(row.get("generated_at_utc")) or _parse_ts(row.get("mtime_utc"))
        if max_age_hours > 0:
            if gen_ts is None or gen_ts < ref - timedelta(hours=float(max_age_hours)):
                continue
        if config_sha256:
            c_want = str(config_sha256)
            if str(row.get("config_sha256") or "") != c_want and str(row.get("effective_config_hash") or "") != c_want:
                continue
        cov = {str(f).upper() for f in (row.get("flows") or [])}
        if want_flows:
            if not cov or cov != want_flows:
                continue
        elif want_syms:
            if row.get("restricted_flows"):
                continue
            cov_syms = {str(s).strip().upper() for s in (row.get("symbols") or []) if str(s).strip()}
            if not cov_syms or cov_syms != want_syms:
                continue
        elif require_unrestricted_when_no_filter:
            if row.get("restricted_flows"):
                continue
        if full is True and not bool(row.get("full")):
            continue
        if full is False and bool(row.get("full")):
            continue
        if seed_carry_from_db is True and not bool(row.get("seed_carry_from_db")):
            continue
        if seed_carry_from_db is False and bool(row.get("seed_carry_from_db")):
            continue
        if want_start is not None:
            r_start = _parse_ts(row.get("start_utc"))
            if r_start is None or abs((r_start - want_start).total_seconds()) > 300.0:
                continue
        if want_end is not None:
            r_end = _parse_ts(row.get("end_utc"))
            if r_end is None or abs((r_end - want_end).total_seconds()) > 300.0:
                continue
        return dict(row, abs_path=str(p))
    return None


def _load_locks(paths: BusPaths) -> dict[str, Any]:
    data = _load_json_file(paths.locks, {"locks": [], "released": []})
    if not isinstance(data, dict) or not isinstance(data.get("locks"), list):
        raise BusError(f"File khóa parity sai schema: {paths.locks}")
    if "released" in data and data["released"] is not None and not isinstance(data["released"], list):
        raise BusError(f"File khóa parity sai schema (released): {paths.locks}")
    return data


def update_locks(
    existing: dict[str, Any],
    parity: Any,
    entries: list[dict[str, Any]],
    roster: dict[str, dict[str, Any]],
    now: datetime,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    if not isinstance(existing, dict) or not isinstance(existing.get("locks", []), list):
        raise BusError("Dữ liệu locks.json sai schema.")
    locks = {str(l.get("flow")).upper(): dict(l) for l in existing.get("locks") or [] if isinstance(l, dict) and l.get("flow")}
    raw_released = existing.get("released")
    history = list(raw_released) if isinstance(raw_released, list) else []
    created: list[dict[str, Any]] = []
    released: list[dict[str, Any]] = []
    per_flow = (parity or {}).get("per_flow") if isinstance(parity, dict) else None
    per_flow = per_flow if isinstance(per_flow, dict) else {}
    run_id = (parity or {}).get("run_id") if isinstance(parity, dict) else None
    parity_ts = _parse_ts((parity or {}).get("generated_at_utc")) if isinstance(parity, dict) else None
    released_keys: set[tuple[str, str]] = {
        (str(h.get("flow") or "").upper(), str(h.get("last_alert_run_id") or h.get("parity_run_id") or ""))
        for h in history
        if isinstance(h, dict) and h.get("flow") and (h.get("last_alert_run_id") or h.get("parity_run_id"))
    }
    for fid_raw, row in per_flow.items():
        fid = str(fid_raw).upper()
        if not isinstance(row, dict) or int(row.get("LOGIC_PARITY_ALERT") or 0) <= 0:
            continue
        if fid in locks:
            locks[fid]["last_alert_run_id"] = run_id
            locks[fid]["alerts"] = int(row.get("LOGIC_PARITY_ALERT") or 0)
            if parity_ts is not None:
                prev_alert_ts = _parse_ts(locks[fid].get("last_alert_utc")) or _parse_ts(locks[fid].get("since_utc"))
                if prev_alert_ts is None or parity_ts > prev_alert_ts:
                    locks[fid]["last_alert_utc"] = _iso(parity_ts)
            continue
        if run_id and (fid, str(run_id)) in released_keys:
            continue
        lock = {
            "flow": fid,
            "symbol": str(row.get("symbol") or roster.get(fid, {}).get("symbol") or ""),
            "reason": "LOGIC_PARITY_ALERT",
            "alerts": int(row.get("LOGIC_PARITY_ALERT") or 0),
            "since_utc": _iso(parity_ts or now),
            "last_alert_utc": _iso(parity_ts or now),
            "parity_run_id": run_id,
            "last_alert_run_id": run_id,
        }
        locks[fid] = lock
        created.append(lock)
    raw_audited = (parity or {}).get("audited_flows") if isinstance(parity, dict) else None
    explicit_audited_flows = (
        {str(x).strip().upper() for x in raw_audited if str(x).strip()}
        if isinstance(raw_audited, list)
        else None
    )
    for fid, lock in list(locks.items()):
        since = _parse_ts(lock.get("since_utc")) or now
        row = per_flow.get(fid)
        release_by: str | None = None
        if (
            isinstance(row, dict)
            and run_id
            and run_id != lock.get("last_alert_run_id")
            and int(row.get("LOGIC_PARITY_ALERT") or 0) == 0
            and parity_ts is not None
            and parity_ts > since
        ):
            release_by = f"parity_clean:{run_id}"
        elif (
            row is None
            and explicit_audited_flows is not None
            and fid in explicit_audited_flows
            and run_id
            and run_id != lock.get("last_alert_run_id")
            and parity_ts is not None
            and parity_ts > since
        ):
            release_by = f"parity_clean:{run_id}"
        if release_by is None:
            last_alert_ts = _parse_ts(lock.get("last_alert_utc")) or since
            journal_floor = max(since, last_alert_ts)
            for e in entries:
                ts = _parse_ts(e.get("logged_at_utc"))
                if (
                    e.get("kind") == "parity_investigation"
                    and e.get("verdict") in LOCK_RELEASE_VERDICTS
                    and _entry_matches_flow(e, fid, allow_all=False)
                    and ts is not None
                    and ts >= journal_floor
                ):
                    release_by = f"journal:{e.get('id')}"
                    break
        if release_by:
            done = dict(lock, released_at_utc=_iso(now), released_by=release_by)
            released.append(done)
            history.append(done)
            del locks[fid]
    deduped_history: list[dict[str, Any]] = []
    seen_hist: set[tuple[str, str, str]] = set()
    for item in history:
        if not isinstance(item, dict):
            continue
        h_key = (
            str(item.get("flow") or "").upper(),
            str(item.get("last_alert_run_id") or item.get("parity_run_id") or ""),
            str(item.get("released_by") or ""),
        )
        if h_key in seen_hist:
            continue
        seen_hist.add(h_key)
        deduped_history.append(item)
    payload = {
        "schema": LOCKS_SCHEMA,
        "updated_at_utc": _iso(now),
        "locks": sorted(locks.values(), key=lambda l: l["flow"]),
        "released": deduped_history[-50:],
    }
    return payload, created, released


def _resolve_parity_alert_release(
    flow: str,
    parity: Any,
    locks_payload: dict[str, Any],
    entries: list[dict[str, Any]],
) -> str | None:
    if not isinstance(parity, dict):
        return None
    fid = flow.strip().upper()
    run_id = str(parity.get("run_id") or "").strip()
    for item in reversed(locks_payload.get("released") or []):
        if not isinstance(item, dict) or str(item.get("flow") or "").upper() != fid:
            continue
        hist_runs = {
            str(item.get("last_alert_run_id") or "").strip(),
            str(item.get("parity_run_id") or "").strip(),
        }
        hist_runs.discard("")
        if run_id and run_id in hist_runs:
            return str(item.get("released_by") or "released")
    parity_ts = _parse_ts(parity.get("generated_at_utc"))
    if parity_ts is not None:
        for e in entries:
            ts = _parse_ts(e.get("logged_at_utc"))
            if (
                e.get("kind") == "parity_investigation"
                and e.get("verdict") in LOCK_RELEASE_VERDICTS
                and _entry_matches_flow(e, fid, allow_all=False)
                and ts is not None
                and ts >= parity_ts
            ):
                return f"journal:{e.get('id')}"
    return None


def find_blocking_locks(root: Path | None = None, *, flow: str | None = None, symbol: str | None = None) -> list[dict[str, Any]]:
    paths = BusPaths(root)
    data = _load_json_file(paths.locks, {"locks": []})
    if not isinstance(data, dict) or not isinstance(data.get("locks"), list):
        raise BusError(f"File khóa parity sai schema: {paths.locks}")
    out: list[dict[str, Any]] = []
    fid = (flow or "").strip().upper()
    sym = (symbol or "").strip().upper()
    for lock in data["locks"]:
        if not isinstance(lock, dict):
            continue
        if fid:
            if str(lock.get("flow") or "").strip().upper() == fid:
                out.append(lock)
        elif sym and str(lock.get("symbol") or "").strip().upper() == sym:
            out.append(lock)
    return out


def _compute_flags(card: dict[str, Any], creeping: set[str], drift_row: dict[str, Any] | None, lock: dict[str, Any] | None) -> list[str]:
    flags: list[str] = []
    fid = card["flow"]
    if lock:
        flags.append("PARITY_LOCKED")
    counts = (card.get("parity") or {}).get("counts") or {}
    if counts.get("LOGIC_PARITY_ALERT"):
        if not lock and (card.get("parity") or {}).get("resolved_by"):
            flags.append("PARITY_RESOLVED_PENDING_REAUDIT")
        else:
            flags.append("PARITY_LOGIC_ALERT")
    if counts.get("LIFECYCLE_DRIFT"):
        flags.append("LIFECYCLE_DRIFT")
    promo = card.get("promotion") or {}
    flags.extend(_verdict_flags(str(promo.get("verdict") or "")))
    if not promo.get("superseded") and (promo.get("sl_alert") or fid in creeping):
        flags.append("CREEPING_SL")
    elif not promo.get("superseded") and promo.get("sl_drift") == "WATCH":
        flags.append("SL_DRIFT_WATCH")
    if drift_row and drift_row.get("status") == rj.DRIFT_DRIFTED:
        flags.append("CONFIG_DRIFTED")
    journal = card.get("journal") or {}
    if journal.get("review_due"):
        flags.append("REVIEW_DUE")
    if journal.get("stale_in_progress"):
        flags.append("IN_PROGRESS_STALE")
    tuning = card.get("tuning") or {}
    if tuning.get("candidates"):
        flags.append("TUNING_CANDIDATE")
    if any(c.get("prior_rejections") for c in tuning.get("candidates") or []):
        flags.append("CANDIDATE_PREVIOUSLY_REJECTED")
    if int((card.get("ops") or {}).get("losing_streak") or 0) >= LOSING_STREAK_MIN:
        flags.append("LOSING_STREAK")
    if (card.get("ops") or {}).get("pending_runtime_sync"):
        flags.append("PENDING_RUNTIME_SYNC")
    perf = card.get("perf") or {}
    if card.get("mode") != "OFF" and perf and (perf.get("status") not in (None, "ok") or perf.get("coverage_ok") is False):
        flags.append("DATA_DEGRADED")
    perf_n = perf.get("n")
    perf_sum_r = perf.get("sum_r")
    perf_pf = perf.get("pf")
    if (
        card.get("mode") != "OFF"
        and isinstance(perf_n, (int, float))
        and 0 < perf_n < 8
        and isinstance(perf_sum_r, (int, float))
        and perf_sum_r <= -2.0
        and (perf_pf is None or float(perf_pf) < 0.70)
        and not journal.get("recent_concluded_14d")
    ):
        flags.append("LOW_SAMPLE_BLEED")
    seen: list[str] = []
    for f in flags:
        if f not in seen:
            seen.append(f)
    return seen


def _card_severity(flags: list[str]) -> str:
    best = "info"
    for f in flags:
        sev = FLAG_RULES.get(f, ("info", None))[0]
        if SEVERITY_RANK[sev] > SEVERITY_RANK[best]:
            best = sev
    return best


def _row_text(card: dict[str, Any]) -> str:
    perf = card.get("perf") or {}
    parts = [card.get("mode") or "?"]
    if perf:
        exp = perf.get("exp")
        parts.append(f"n={perf.get('n', 0)} exp={exp:+.2f}" if isinstance(exp, (int, float)) else f"n={perf.get('n', 0)}")
        if perf.get("pf") is not None:
            parts.append(f"pf={perf['pf']}")
    counts = (card.get("parity") or {}).get("counts")
    if counts:
        parts.append("par=" + ",".join(f"{k[:5]}{v}" for k, v in counts.items()))
    promo = (card.get("promotion") or {}).get("verdict")
    if promo:
        parts.append(f"gate={promo}")
    return " ".join(parts)


def _evidence_fingerprint(flag: str, card: dict[str, Any], metas: dict[str, dict[str, Any]], now: datetime) -> str:
    if flag in ("PARITY_LOGIC_ALERT", "LIFECYCLE_DRIFT"):
        return str((card.get("parity") or {}).get("run_id") or metas.get("parity", {}).get("sha16"))
    if flag in ("DEMOTE_CANDIDATE", "PROMOTE_READY", "CREEPING_SL"):
        promo = card.get("promotion") or {}
        iso = now.date().isocalendar()
        return f"{promo.get('verdict')}:{promo.get('sl_drift')}:{iso[0]}W{iso[1]}"
    if flag == "REVIEW_DUE":
        return ",".join((card.get("journal") or {}).get("review_due") or [])
    if flag == "CONFIG_DRIFTED":
        return str(card.get("config_hash"))
    return str(metas.get("recommendations", {}).get("sha16"))


def _read_events(paths: BusPaths) -> list[dict[str, Any]]:
    if not paths.events.exists():
        return []
    out: list[dict[str, Any]] = []
    for line in paths.events.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict):
            out.append(obj)
    return out


def _write_events(paths: BusPaths, events: list[dict[str, Any]]) -> None:
    paths.events.parent.mkdir(parents=True, exist_ok=True)
    tmp = paths.events.with_name(f"{paths.events.name}.tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}")
    try:
        tmp.write_text("".join(_dumps_compact(e) + "\n" for e in events), encoding="utf-8")
        _replace_with_retry(tmp, paths.events)
    finally:
        if tmp.exists():
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass


def append_event(paths: BusPaths, event: dict[str, Any], now: datetime | None = None) -> dict[str, Any]:
    ts = now or _utc_now()
    ev = {"schema": EVENT_SCHEMA, "id": f"ev_{ts.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:6]}", "at_utc": _iso(ts), **event}
    with _AtomicFileLock(paths.bus / "events.lock"):
        events = _read_events(paths)
        events.append(ev)
        _write_events(paths, events)
    return ev


def _emit_events(paths: BusPaths, cards: dict[str, dict[str, Any]], metas: dict[str, dict[str, Any]], extra: list[dict[str, Any]], now: datetime) -> list[dict[str, Any]]:
    with _AtomicFileLock(paths.bus / "events.lock"):
        events = _read_events(paths)
        cutoff = now - timedelta(days=EVENT_RETENTION_DAYS)
        events = [e for e in events if (ev_ts := _parse_ts(e.get("at_utc"))) is not None and ev_ts >= cutoff]
        known = {str(e.get("dedupe_key")) for e in events}
        fresh: list[dict[str, Any]] = []
        candidates: list[dict[str, Any]] = list(extra)
        for fid, card in cards.items():
            for flag in card.get("flags") or []:
                sev, _kind = FLAG_RULES.get(flag, ("info", None))
                if SEVERITY_RANK[sev] < SEVERITY_RANK["warn"]:
                    continue
                candidates.append(
                    {
                        "type": flag,
                        "flow": fid,
                        "symbol": card.get("symbol"),
                        "mode": card.get("mode"),
                        "severity": sev,
                        "source": "agent_bus.build",
                        "dedupe_key": f"{flag}:{fid}:{_evidence_fingerprint(flag, card, metas, now)}",
                    }
                )
        for c in candidates:
            if c["dedupe_key"] in known:
                continue
            known.add(c["dedupe_key"])
            ev = {"schema": EVENT_SCHEMA, "id": f"ev_{now.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:6]}", "at_utc": _iso(now), **c}
            fresh.append(ev)
        _write_events(paths, events + fresh)
    return fresh


def _load_tasks(paths: BusPaths) -> dict[str, Any]:
    data = _load_json_file(paths.tasks, {"schema": TASKS_SCHEMA, "tasks": []})
    if not isinstance(data, dict) or not isinstance(data.get("tasks"), list):
        raise BusError(f"File tasks sai schema: {paths.tasks}")
    return data


def _priority(severity: str, mode: str | None) -> int:
    return min(5, SEVERITY_RANK.get(severity, 1) + (1 if (mode or "").upper() == "LIVE" else 0))


def _new_task(kind: str, flow: str, symbol: str | None, mode: str | None, severity: str, title: str, source: str, now: datetime, ttl_days: int, events: list[str], evidence: list[str] | None = None) -> dict[str, Any]:
    return {
        "id": f"T{now.strftime('%Y%m%d%H%M%S')}{uuid.uuid4().hex[:4]}",
        "kind": kind,
        "flow": flow,
        "symbol": symbol,
        "mode": mode,
        "priority": _priority(severity, mode),
        "severity": severity,
        "status": "OPEN",
        "title": _clip(title, 160),
        "source": source,
        "created_at_utc": _iso(now),
        "expires_at_utc": _iso(now + timedelta(days=ttl_days)),
        "events": events,
        "evidence": evidence or [],
        "context_cmd": f".venv\\Scripts\\python.exe tools/agent_bus.py card --flows {flow}",
        "claimed_by": None,
        "claimed_at_utc": None,
        "done_at_utc": None,
        "journal_id": None,
        "note": None,
    }


def route_events(paths: BusPaths, events: list[dict[str, Any]], now: datetime, ttl_days: int = DEFAULT_TASK_TTL_DAYS) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {"created": [], "merged": [], "expired": []}
    with _AtomicFileLock(paths.bus / "tasks.lock"):
        data = _load_tasks(paths)
        tasks: list[dict[str, Any]] = data["tasks"]
        for t in tasks:
            exp = _parse_ts(t.get("expires_at_utc"))
            if t.get("status") == "OPEN" and exp is not None and exp <= now:
                t["status"] = "EXPIRED"
                result["expired"].append(t["id"])
        for ev in events:
            kind = FLAG_RULES.get(str(ev.get("type")), ("info", None))[1]
            if not kind:
                continue
            flow = str(ev.get("flow") or "").upper()
            existing = next((t for t in tasks if t.get("flow") == flow and t.get("kind") == kind and t.get("status") in OPEN_TASK_STATUSES), None)
            if existing is not None:
                existing.setdefault("events", []).append(ev["id"])
                existing["priority"] = max(int(existing.get("priority") or 1), _priority(str(ev.get("severity")), ev.get("mode")))
                if existing.get("status") == "OPEN":
                    existing["expires_at_utc"] = _iso(now + timedelta(days=ttl_days))
                result["merged"].append(existing["id"])
                continue
            task = _new_task(kind, flow, ev.get("symbol"), ev.get("mode"), str(ev.get("severity") or "warn"), f"{kind} {flow}: {ev.get('type')}", str(ev.get("source") or "agent_bus"), now, ttl_days, [ev["id"]])
            tasks.append(task)
            result["created"].append(task["id"])
        data["schema"] = TASKS_SCHEMA
        data["updated_at_utc"] = _iso(now)
        _write_json_atomic(paths.tasks, data)
    return result


def build(
    root: Path | None = None,
    *,
    now: datetime | None = None,
    config_resolver: ConfigResolver | None = None,
    route: bool = True,
    write: bool = True,
) -> dict[str, Any]:
    paths = BusPaths(root)
    ts = now or _utc_now()
    seed, m_seed = load_source(paths.seed, paths)
    recs, m_recs = load_source(paths.recommendations, paths)
    parity, m_parity = load_source(paths.parity, paths)
    promo, m_promo = load_source(paths.promotion_input, paths)
    state, m_state = load_source(paths.state, paths)
    monthly, m_monthly = load_source(paths.monthly, paths)
    journal_rows, m_journal = load_source(paths.journal, paths, jsonl=True)
    changes, m_changes = load_source(paths.param_changes, paths, jsonl=True)
    ledger_rows, m_ledger = load_source(paths.config_ledger, paths, jsonl=True)
    metas = {
        "flows_seed": m_seed,
        "recommendations": m_recs,
        "parity": m_parity,
        "promotion": m_promo,
        "routine_state": m_state,
        "monthly": m_monthly,
        "research_journal": m_journal,
        "param_changes": m_changes,
        "config_ledger": m_ledger,
    }
    for key, obj in (("recommendations", recs), ("parity", parity), ("promotion", promo), ("monthly", monthly)):
        gen = obj.get("generated_at_utc") or obj.get("generated_at") if isinstance(obj, dict) else None
        if gen:
            metas[key]["generated_at_utc"] = gen
    if isinstance(recs, dict):
        metas["recommendations"]["run_id"] = (recs.get("provenance") or {}).get("run_id")
    if isinstance(parity, dict):
        metas["parity"]["run_id"] = parity.get("run_id")
    degraded: list[str] = [
        f"{k}:{v['status']}"
        for k, v in metas.items()
        if v["status"] != "ok" and not (k == "config_ledger" and v["status"] == "missing")
    ]
    if m_seed["status"] != "ok":
        raise BusError(f"Không đọc được roster SSOT {paths.rel(paths.seed)} ({m_seed['status']}) — dừng build (fail-closed).")
    entries = [e for e in (journal_rows or []) if e.get("logged_at_utc") and isinstance(e.get("flows"), list)]
    drift_rows: dict[str, dict[str, Any]] = {}
    drift_source = None
    current: dict[str, dict[str, Any]] = {}
    try:
        current, drift_source, drift_degraded = rj.load_current_configs(config_resolver, paths.seed)
        degraded.extend(f"drift:{d}" for d in drift_degraded)
    except Exception as exc:
        degraded.append(_clip(f"drift_unavailable:{type(exc).__name__}:{exc}", 200))
    roster = _resolve_roster(seed, recs, state, current if drift_source == rj.SOURCE_EFFECTIVE_RUNTIME else None)
    if current:
        try:
            for row in rj.compute_drift(entries, current, sorted(roster)):
                drift_rows[row["flow"]] = row
        except Exception as exc:
            degraded.append(_clip(f"drift_compute_failed:{type(exc).__name__}:{exc}", 200))
    parity_trusted = True
    if isinstance(parity, dict):
        cfg_audit = parity.get("config_and_storage_audit") or {}
        if cfg_audit.get("config_hash_match") is False or cfg_audit.get("degraded"):
            parity_trusted = False
            degraded.append("parity:config_hash_mismatch_or_degraded")
    promo_idx, promo_source, creeping, promo_ts = _promotion_index(promo, monthly)
    ds_analytics = _load_dataset_analytics(paths, roster, current_configs=current)
    gate_cf_map = _load_gate_counterfactuals(paths, ts, roster=roster, current_configs=current)
    boss_report = _load_boss_scorecard(paths, ts)
    if write:
        paths.bus.mkdir(parents=True, exist_ok=True)
        with _AtomicFileLock(paths.bus / "locks.lock"):
            existing_locks = _load_locks(paths)
            locks_payload, locks_created, locks_released = update_locks(
                existing_locks, parity if parity_trusted else None, entries, roster, ts
            )
            _write_json_atomic(paths.locks, locks_payload)
    else:
        existing_locks = _load_locks(paths)
        locks_payload, locks_created, locks_released = update_locks(
            existing_locks, parity if parity_trusted else None, entries, roster, ts
        )
    lock_by_flow = {l["flow"]: l for l in locks_payload["locks"]}
    spec = (recs or {}).get("specialized_flows") if isinstance(recs, dict) else {}
    cards: dict[str, dict[str, Any]] = {}
    for fid in sorted(roster):
        info = roster[fid]
        perf, tuning = _tuning_block((spec or {}).get(fid))
        ds_flow = ds_analytics.get(fid) or {}
        for ds_k in ("funnel", "by_session", "co_entry_overlap"):
            if ds_k in ds_flow:
                perf[ds_k] = ds_flow[ds_k]
        journal = _journal_block(fid, entries, ts)
        drift_row = drift_rows.get(fid)
        current_hash = (drift_row or {}).get("current_hash")
        promo_superseded = _promotion_superseded_by(
            fid,
            info.get("symbol"),
            promo_idx.get(fid),
            promo_ts,
            current_hash,
            entries,
            changes or [],
            ledger_rows or [],
        )
        for cand in tuning["candidates"]:
            prior = [
                {"id": r["id"], "at": r["at"], "same_config": bool(current_hash and r.get("config_hash") == current_hash)}
                for r in journal["rejected"]
                if _param_mentioned(cand["param"], r.get("tested") or "")
            ]
            if prior:
                cand["prior_rejections"] = prior
        parity_block = _parity_block(fid, parity) if parity_trusted else {"covered": False, "report": "untrusted"}
        if lock_by_flow.get(fid) is None and (parity_block.get("counts") or {}).get("LOGIC_PARITY_ALERT"):
            resolved_by = _resolve_parity_alert_release(fid, parity, locks_payload, entries)
            if resolved_by:
                parity_block["resolved_by"] = resolved_by
        card: dict[str, Any] = {
            "schema": CARD_SCHEMA,
            "flow": fid,
            "symbol": info.get("symbol"),
            "mode": info.get("mode"),
            "role": info.get("role"),
            "generated_at_utc": _iso(ts),
            "config_hash": current_hash,
            "perf": perf,
            "tuning": tuning,
            "parity": parity_block,
            "promotion": _promotion_block(
                promo_idx.get(fid),
                promo_source,
                mode=info.get("mode"),
                superseded_by=promo_superseded,
            ),
            "journal": journal,
            "drift": {"status": (drift_row or {}).get("status"), "keys": sorted(((drift_row or {}).get("changes") or {}).keys())},
            "ops": _ops_block(
                fid,
                state,
                changes or [],
                ts,
                symbol=info.get("symbol"),
                entries=entries,
                ledger_rows=ledger_rows or [],
                gate_stats=gate_cf_map.get(fid),
            ),
            "lock": lock_by_flow.get(fid),
            "open_tasks": [],
            "sources": {k: v.get("sha16") for k, v in metas.items()},
        }
        if fid in (boss_report.get("by_flow") or {}):
            card["boss"] = boss_report["by_flow"][fid]
        card["flags"] = _compute_flags(card, creeping, drift_row, lock_by_flow.get(fid))
        card["severity"] = _card_severity(card["flags"])
        cards[fid] = card
    extra_events = [
        {
            "type": "PARITY_LOCK_RELEASED",
            "flow": l["flow"],
            "symbol": l.get("symbol"),
            "severity": "info",
            "source": "agent_bus.locks",
            "released_by": l.get("released_by"),
            "dedupe_key": f"PARITY_LOCK_RELEASED:{l['flow']}:{l.get('since_utc')}",
        }
        for l in locks_released
    ]
    route_result: dict[str, list[str]] = {"created": [], "merged": [], "expired": []}
    fresh_events: list[dict[str, Any]] = []
    if write:
        paths.bus.mkdir(parents=True, exist_ok=True)
        fresh_events = _emit_events(paths, cards, metas, extra_events, ts)
        if route:
            route_result = route_events(paths, fresh_events, ts)
    try:
        tasks = _load_tasks(paths)["tasks"]
    except BusError as exc:
        degraded.append(_clip(str(exc), 200))
        tasks = []
    open_tasks = [t for t in tasks if t.get("status") in OPEN_TASK_STATUSES]
    for t in open_tasks:
        card = cards.get(str(t.get("flow")).upper())
        if card is not None:
            card["open_tasks"].append({"id": t["id"], "kind": t.get("kind"), "prio": t.get("priority"), "status": t.get("status")})
    attention = sorted(
        (
            {"flow": c["flow"], "sym": c["symbol"], "mode": c["mode"], "sev": c["severity"], "flags": c["flags"]}
            for c in cards.values()
            if any(SEVERITY_RANK[FLAG_RULES.get(f, ("info", None))[0]] >= SEVERITY_RANK["warn"] or f == "TUNING_CANDIDATE" for f in c["flags"])
        ),
        key=lambda r: (-SEVERITY_RANK[r["sev"]], 0 if r["mode"] == "LIVE" else 1, r["flow"]),
    )
    attention_ids = {a["flow"] for a in attention}
    health = (state or {}).get("rolling_7d_health") if isinstance(state, dict) else None
    liq = (state or {}).get("liquidity_and_macro_memory") if isinstance(state, dict) else None
    parity_summary = None
    if isinstance(parity, dict):
        parity_summary = {
            "status": parity.get("status"),
            "run_id": parity.get("run_id"),
            "window": [parity.get("start_utc"), parity.get("end_utc")],
            "counts": (parity.get("summary") or {}).get("counts"),
            "trusted": parity_trusted,
        }
    apply_count = len((recs or {}).get("apply") or []) if isinstance(recs, dict) else 0
    symbol_candidates: list[dict[str, Any]] = []
    for sym, srec in (((recs or {}).get("symbols") or {}) if isinstance(recs, dict) else {}).items():
        _sperf, stun = _tuning_block(srec if isinstance(srec, dict) else None)
        for cand in stun["candidates"]:
            symbol_candidates.append(dict(cand, symbol=sym))
    digest = {
        "schema": DIGEST_SCHEMA,
        "generated_at_utc": _iso(ts),
        "sources": metas,
        "degraded": degraded,
        "drift_source": drift_source,
        "global": {
            "live_7d": _stats_compact((health or {}).get("live_7d")) if isinstance(health, dict) else None,
            "paper_7d": _stats_compact((health or {}).get("paper_isolated_7d")) if isinstance(health, dict) else None,
            "parity": parity_summary,
            "tuning_run_id": metas["recommendations"].get("run_id"),
            "apply_count": apply_count,
            "symbol_candidates": symbol_candidates,
            "monthly_flags": _sanitize_monthly_flags(
                monthly,
                ts=ts,
                roster=roster,
                entries=entries,
                changes=changes or [],
                ledger_rows=ledger_rows or [],
            ),
            "upcoming_blackouts": len((liq or {}).get("upcoming_blackouts") or []) if isinstance(liq, dict) else None,
            "boss": boss_report.get("global"),
        },
        "counts": {"flows": len(cards), "attention": len(attention), "locks": len(locks_payload["locks"]), "open_tasks": len(open_tasks)},
        "attention": attention,
        "healthy": [f for f in sorted(cards) if f not in attention_ids],
        "locks": [{"flow": l["flow"], "since": l.get("since_utc"), "reason": l.get("reason")} for l in locks_payload["locks"]],
        "open_tasks": [
            {"id": t["id"], "kind": t.get("kind"), "flow": t.get("flow"), "prio": t.get("priority"), "status": t.get("status")}
            for t in sorted(open_tasks, key=lambda t: (-int(t.get("priority") or 0), str(t.get("created_at_utc"))))[:10]
        ],
        "rows": {fid: _row_text(c) for fid, c in cards.items()},
        "build": {
            "new_events": [e["id"] for e in fresh_events],
            "tasks": route_result,
            "locks_created": [l["flow"] for l in locks_created],
            "locks_released": [l["flow"] for l in locks_released],
        },
    }
    if write:
        paths.cards.mkdir(parents=True, exist_ok=True)
        for fid, card in cards.items():
            _write_json_atomic(paths.cards / f"{fid}.json", card)
        for stale in paths.cards.glob("*.json"):
            if stale.stem not in cards:
                stale.unlink(missing_ok=True)
        _write_json_atomic(paths.digest, digest)
        _write_json_atomic(paths.history / f"digest_{ts.strftime('%Y%m%d')}.json", digest)
        index_manifests(paths.root, write=True)
    return {"digest": digest, "cards": cards}


def check_staleness(paths: BusPaths, digest: dict[str, Any]) -> list[str]:
    stale: list[str] = []
    sources_map = digest.get("sources") if isinstance(digest.get("sources"), dict) else {}
    for name, path in paths.source_map().items():
        rec_meta = sources_map.get(name)
        recorded = rec_meta.get("sha16") if isinstance(rec_meta, dict) else None
        current = _sha16(path) if path.exists() else None
        if recorded != current:
            stale.append(name)
    return stale


def load_digest(root: Path | None = None, *, allow_stale: bool = False) -> dict[str, Any]:
    paths = BusPaths(root)
    digest = _load_json_file(paths.digest, None)
    if not isinstance(digest, dict) or digest.get("schema") != DIGEST_SCHEMA:
        raise BusError("Chưa có digest hợp lệ — chạy `tools/agent_bus.py build` trước.")
    stale = check_staleness(paths, digest)
    digest = dict(digest, stale_sources=stale)
    if stale and not allow_stale:
        raise BusError(f"Digest lỗi thời so với nguồn gốc ({', '.join(stale)}) — chạy lại `tools/agent_bus.py build` (fail-closed).")
    return digest


def load_cards(root: Path | None, flows: list[str], *, allow_stale: bool = False) -> dict[str, Any]:
    clean_flows = [str(f).strip().upper() for f in (flows or []) if str(f).strip()]
    if not clean_flows:
        raise BusError("Phải cung cấp ít nhất một mã luồng cho flow card.")
    paths = BusPaths(root)
    digest = load_digest(root, allow_stale=allow_stale)
    out: dict[str, Any] = {}
    missing: list[str] = []
    for fid in clean_flows:
        path = paths.cards / f"{fid}.json"
        card = _load_json_file(path, None)
        if not isinstance(card, dict) or card.get("schema") != CARD_SCHEMA:
            missing.append(fid)
            continue
        out[fid] = card
    if missing:
        raise BusError(f"Không có flow card cho: {', '.join(missing)}")
    return {"generated_at_utc": digest.get("generated_at_utc"), "stale_sources": digest.get("stale_sources"), "cards": out}


def _md_section(md_text: str, flow: str) -> str:
    lines = md_text.splitlines()
    tag = f"[{flow}]"
    start = None
    level = 0
    for i, line in enumerate(lines):
        if line.startswith("#") and tag in line:
            start = i
            level = len(line) - len(line.lstrip("#"))
            break
    if start is None:
        return ""
    end = len(lines)
    for j in range(start + 1, len(lines)):
        ln = lines[j]
        if ln.startswith("#"):
            lvl = len(ln) - len(ln.lstrip("#"))
            if lvl <= level:
                end = j
                break
    return "\n".join(lines[start:end]).strip()


def detail(root: Path | None, flow: str, section: str, *, with_snapshot: bool = False) -> Any:
    paths = BusPaths(root)
    fid = flow.strip().upper()
    if section not in DETAIL_SECTIONS:
        raise BusError(f"Section không hợp lệ: {section} (chọn {', '.join(DETAIL_SECTIONS)})")
    if section == "tuning":
        recs, meta = load_source(paths.recommendations, paths)
        if meta["status"] != "ok":
            raise BusError(f"recommendations.json {meta['status']}")
        return {"run_id": (recs.get("provenance") or {}).get("run_id"), "flow": (recs.get("specialized_flows") or {}).get(fid)}
    if section == "parity":
        parity, meta = load_source(paths.parity, paths)
        if meta["status"] != "ok":
            raise BusError(f"parity report {meta['status']}")
        return {
            "run_id": parity.get("run_id"),
            "per_flow": (parity.get("per_flow") or {}).get(fid),
            "items": [i for i in parity.get("items") or [] if str(i.get("flow_id")).upper() == fid],
            "config_and_storage_audit": parity.get("config_and_storage_audit"),
        }
    if section == "promotion":
        promo, _ = load_source(paths.promotion_input, paths)
        monthly, _ = load_source(paths.monthly, paths)
        idx, source, _creep, promo_ts = _promotion_index(promo, monthly)
        raw_entry = idx.get(fid)
        entries, _bad = rj.load_entries(paths.journal)
        changes, _ = load_source(paths.param_changes, paths, jsonl=True)
        ledger_rows, _ = load_source(paths.config_ledger, paths, jsonl=True)
        cur_hash = None
        sym_val = (raw_entry or {}).get("symbol") if isinstance(raw_entry, dict) else None
        try:
            current, _, _ = rj.load_current_configs(seed_path=paths.seed)
            if fid in current and isinstance(current[fid], dict):
                cur_hash = rj.strategy_hash(current[fid])
                sym_val = sym_val or current[fid].get("symbol")
        except Exception:
            pass
        sup = _promotion_superseded_by(fid, sym_val, raw_entry, promo_ts, cur_hash, entries, changes or [], ledger_rows or [])
        out_p: dict[str, Any] = {"source": source, "entry": raw_entry}
        if sup:
            out_p["superseded"] = True
            out_p["superseded_by"] = sup
        return out_p
    if section == "journal":
        entries, _bad = rj.load_entries(paths.journal)
        out = []
        for e in sorted(entries, key=rj._entry_sort_epoch_us, reverse=True):
            if not _entry_matches_flow(e, fid):
                continue
            row = dict(e)
            if not with_snapshot:
                row.pop("config_snapshot", None)
                row["config_hash"] = (row.get("config_hash") or {}).get(fid)
            out.append(row)
        return out
    if section == "drift":
        entries, _bad = rj.load_entries(paths.journal)
        current, source, degraded = rj.load_current_configs(seed_path=paths.seed)
        rows = rj.compute_drift(entries, current, [fid])
        return {"config_source": source, "degraded": degraded, "row": rows[0] if rows else None}
    if section == "boss":
        rep = _load_boss_scorecard(paths, _utc_now())
        if fid and fid != "ALL":
            return {
                "global": rep.get("global"),
                "flow": (rep.get("by_flow") or {}).get(fid),
                "items": [it for it in (rep.get("items") or []) if it.get("flow") == fid],
            }
        return rep
    if section == "ledger":
        rows, _ = load_source(paths.config_ledger, paths, jsonl=True)
        filtered = [r for r in (rows or []) if not fid or fid == "ALL" or str(r.get("flow") or "").upper() == fid]
        return {"flow": fid, "entries": filtered[-30:]}
    if section == "manifests":
        idx = index_manifests(paths.root, write=False)
        items_m = [
            m
            for m in (idx.get("manifests") or [])
            if not fid or fid == "ALL" or not m.get("flows") or fid in {str(x).upper() for x in m["flows"]}
        ]
        return {"flow": fid, "manifests": items_m[:20]}
    if not paths.tuning_md.exists():
        raise BusError(f"Thiếu {paths.rel(paths.tuning_md)}")
    return _md_section(paths.tuning_md.read_text(encoding="utf-8", errors="replace"), fid)


def rollup(root: Path | None = None, *, days: int = 30, now: datetime | None = None) -> dict[str, Any]:
    paths = BusPaths(root)
    ts = now or _utc_now()
    cutoff = (ts - timedelta(days=days)).strftime("%Y%m%d")
    snapshots = []
    for p in sorted(paths.history.glob("digest_*.json")):
        stamp = p.stem.replace("digest_", "")
        if stamp < cutoff:
            continue
        try:
            snapshots.append(json.loads(p.read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError):
            continue
    per_flow: dict[str, dict[str, Any]] = {}
    for snap in snapshots:
        for a in snap.get("attention") or []:
            slot = per_flow.setdefault(a["flow"], {"days_in_attention": 0, "flags": {}, "mode": a.get("mode")})
            slot["days_in_attention"] += 1
            for f in a.get("flags") or []:
                slot["flags"][f] = slot["flags"].get(f, 0) + 1
    events = [
        e
        for e in _read_events(paths)
        if (ev_ts := _parse_ts(e.get("at_utc"))) is not None and ev_ts >= ts - timedelta(days=days)
    ]
    ev_counts: dict[str, int] = {}
    for e in events:
        ev_counts[str(e.get("type"))] = ev_counts.get(str(e.get("type")), 0) + 1
    tasks = _load_tasks(paths)["tasks"]
    task_counts: dict[str, int] = {}
    for t in tasks:
        created = _parse_ts(t.get("created_at_utc"))
        if created is not None and created >= ts - timedelta(days=days):
            task_counts[str(t.get("status"))] = task_counts.get(str(t.get("status")), 0) + 1
    return {
        "window_days": days,
        "snapshots": len(snapshots),
        "per_flow": dict(sorted(per_flow.items(), key=lambda kv: -kv[1]["days_in_attention"])),
        "event_counts": ev_counts,
        "task_counts": task_counts,
    }


def _find_task(tasks: list[dict[str, Any]], task_id: str) -> dict[str, Any]:
    for t in tasks:
        if t.get("id") == task_id:
            return t
    raise BusError(f"Không tìm thấy task {task_id}")


def task_add(root: Path | None, *, kind: str, flows: list[str], title: str, source: str, priority: int | None = None, evidence: list[str] | None = None, ttl_days: int = DEFAULT_TASK_TTL_DAYS, now: datetime | None = None) -> list[dict[str, Any]]:
    paths = BusPaths(root)
    ts = now or _utc_now()
    if int(ttl_days) < 1:
        raise BusError(f"ttl_days phải >= 1 (nhận {ttl_days!r}).")
    if kind not in TASK_COMPLETION_KINDS:
        raise BusError(f"kind không hợp lệ: {kind} (chọn {', '.join(sorted(TASK_COMPLETION_KINDS))})")
    known = rj.load_known_flows(paths.seed)
    norm = rj.normalize_flows(",".join(flows), known)
    targets = sorted(known) if norm == [rj.ALL_FLOWS_TOKEN] else norm
    created: list[dict[str, Any]] = []
    with _AtomicFileLock(paths.bus / "tasks.lock"):
        data = _load_tasks(paths)
        for fid in targets:
            if any(t.get("flow") == fid and t.get("kind") == kind and t.get("status") in OPEN_TASK_STATUSES for t in data["tasks"]):
                continue
            task = _new_task(kind, fid, known.get(fid), None, "warn", title, source, ts, ttl_days, [], evidence)
            if priority is not None:
                task["priority"] = max(1, min(5, int(priority)))
            data["tasks"].append(task)
            created.append(task)
        data["schema"] = TASKS_SCHEMA
        data["updated_at_utc"] = _iso(ts)
        _write_json_atomic(paths.tasks, data)
    return created


def task_claim(root: Path | None, *, task_id: str | None = None, kind: str | None = None, agent: str | None = None, now: datetime | None = None) -> dict[str, Any] | None:
    paths = BusPaths(root)
    ts = now or _utc_now()
    with _AtomicFileLock(paths.bus / "tasks.lock"):
        data = _load_tasks(paths)
        expired_any = False
        for t_item in data["tasks"]:
            exp = _parse_ts(t_item.get("expires_at_utc"))
            if t_item.get("status") == "OPEN" and exp is not None and exp <= ts:
                t_item["status"] = "EXPIRED"
                expired_any = True
        if task_id:
            task = _find_task(data["tasks"], task_id)
            if task.get("status") != "OPEN":
                if expired_any:
                    data["schema"] = TASKS_SCHEMA
                    data["updated_at_utc"] = _iso(ts)
                    _write_json_atomic(paths.tasks, data)
                raise BusError(f"Task {task_id} đang {task.get('status')}, không claim được.")
        else:
            pool = [t for t in data["tasks"] if t.get("status") == "OPEN" and (kind is None or t.get("kind") == kind)]
            if not pool:
                if expired_any:
                    data["schema"] = TASKS_SCHEMA
                    data["updated_at_utc"] = _iso(ts)
                    _write_json_atomic(paths.tasks, data)
                return None
            task = sorted(pool, key=lambda t: (-int(t.get("priority") or 0), str(t.get("created_at_utc"))))[0]
        task["status"] = "CLAIMED"
        task["claimed_by"] = agent or f"pid{os.getpid()}"
        task["claimed_at_utc"] = _iso(ts)
        data["updated_at_utc"] = _iso(ts)
        _write_json_atomic(paths.tasks, data)
    return task


def task_complete(
    root: Path | None,
    *,
    task_id: str,
    journal_id: str,
    note: str | None = None,
    agent: str | None = None,
    force: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    paths = BusPaths(root)
    ts = now or _utc_now()
    entries, _bad = rj.load_entries(paths.journal)
    entry = next((e for e in entries if e.get("id") == journal_id), None)
    if entry is None:
        raise BusError(f"Không tìm thấy mục nhật ký R&D {journal_id} — phải ghi `research_journal.py add` trước khi đóng task.")
    caller = str(agent or "").strip()
    with _AtomicFileLock(paths.bus / "tasks.lock"):
        data = _load_tasks(paths)
        task = _find_task(data["tasks"], task_id)
        if task.get("status") not in OPEN_TASK_STATUSES:
            raise BusError(f"Task {task_id} đang {task.get('status')}, không đóng được.")
        claimed_owner = str(task.get("claimed_by") or "").strip()
        if task.get("status") == "CLAIMED" and claimed_owner and caller != claimed_owner and not force:
            caller_lbl = caller or "<unidentified>"
            raise BusError(
                f"Task {task_id} đang được giữ bởi '{claimed_owner}', agent '{caller_lbl}' không được đóng đè (dùng --force nếu cần cưỡng chế)."
            )
        if not _entry_matches_flow(entry, str(task.get("flow"))):
            raise BusError(f"Mục {journal_id} không bao phủ luồng {task.get('flow')}.")
        allowed = TASK_COMPLETION_KINDS.get(str(task.get("kind")), frozenset())
        if entry.get("kind") not in allowed:
            raise BusError(f"Mục {journal_id} kind={entry.get('kind')} không hợp lệ cho task {task.get('kind')} (cần {', '.join(sorted(allowed))}).")
        if entry.get("verdict") not in CONCLUDED_VERDICTS:
            raise BusError(f"Mục {journal_id} verdict={entry.get('verdict')} chưa kết luận — không đóng task.")
        logged = _parse_ts(entry.get("logged_at_utc"))
        created = _parse_ts(task.get("created_at_utc"))
        if logged is None or created is None or logged < created:
            raise BusError(f"Mục {journal_id} ghi trước khi task được tạo — không phải bằng chứng cho task này.")
        task["status"] = "DONE"
        task["done_at_utc"] = _iso(ts)
        task["completed_by"] = caller or claimed_owner or None
        task["journal_id"] = journal_id
        task["verdict"] = entry.get("verdict")
        task["note"] = _clip(note, 300) or None
        data["updated_at_utc"] = _iso(ts)
        _write_json_atomic(paths.tasks, data)
    return task


def task_dismiss(
    root: Path | None,
    *,
    task_id: str,
    reason: str,
    agent: str | None = None,
    force: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    if not reason or not reason.strip():
        raise BusError("Bắt buộc --reason khi dismiss task.")
    paths = BusPaths(root)
    ts = now or _utc_now()
    caller = str(agent or "").strip()
    with _AtomicFileLock(paths.bus / "tasks.lock"):
        data = _load_tasks(paths)
        task = _find_task(data["tasks"], task_id)
        if task.get("status") not in OPEN_TASK_STATUSES:
            raise BusError(f"Task {task_id} đang {task.get('status')}, không dismiss được.")
        claimed_owner = str(task.get("claimed_by") or "").strip()
        if task.get("status") == "CLAIMED" and claimed_owner and caller != claimed_owner and not force:
            caller_lbl = caller or "<unidentified>"
            raise BusError(
                f"Task {task_id} đang được giữ bởi '{claimed_owner}', agent '{caller_lbl}' không được dismiss đè (dùng --force nếu cần cưỡng chế)."
            )
        task["status"] = "DISMISSED"
        task["done_at_utc"] = _iso(ts)
        task["dismissed_by"] = caller or claimed_owner or None
        task["note"] = _clip(reason, 300)
        data["updated_at_utc"] = _iso(ts)
        _write_json_atomic(paths.tasks, data)
    return task


def task_list(root: Path | None, *, status: str | None = None, flow: str | None = None) -> list[dict[str, Any]]:
    tasks = _load_tasks(BusPaths(root))["tasks"]
    out = []
    for t in tasks:
        if status and status.upper() != "ALL" and t.get("status") != status.upper():
            continue
        if flow and t.get("flow") != flow.upper():
            continue
        out.append(
            {
                k: t.get(k)
                for k in (
                    "id",
                    "kind",
                    "flow",
                    "priority",
                    "status",
                    "title",
                    "created_at_utc",
                    "expires_at_utc",
                    "claimed_by",
                    "completed_by",
                    "journal_id",
                    "context_cmd",
                )
            }
        )
    return sorted(out, key=lambda t: (-int(t.get("priority") or 0), str(t.get("created_at_utc"))))


def render_digest_md(digest: dict[str, Any]) -> str:
    g = digest.get("global") or {}
    par = g.get("parity") or {}
    lines = [f"# AGENT BUS DIGEST @ {digest.get('generated_at_utc')}"]
    lv = g.get("live_7d") or {}
    pp = g.get("paper_7d") or {}
    lines.append(f"- 7d LIVE n={lv.get('n')} WR={lv.get('wr')} PF={lv.get('pf')} | PAPER n={pp.get('n')} WR={pp.get('wr')} PF={pp.get('pf')}")
    lines.append(f"- Parity {par.get('status')} run={par.get('run_id')} trusted={par.get('trusted')} counts={_dumps_compact(par.get('counts'))}")
    lines.append(f"- Tuning run={g.get('tuning_run_id')} apply={g.get('apply_count')} | blackouts={g.get('upcoming_blackouts')}")
    boss_g = g.get("boss")
    if isinstance(boss_g, dict) and boss_g.get("reviews_30d"):
        lines.append(
            f"- Boss 30d reviews={boss_g.get('reviews_30d')} enter={boss_g.get('enter_now')} "
            f"veto_matched={boss_g.get('veto_matched_n')} saved_sl={boss_g.get('veto_saved_sl')} "
            f"missed_win={boss_g.get('veto_missed_win')} net_saved_r={boss_g.get('veto_net_saved_r')}"
        )
    if digest.get("degraded"):
        lines.append(f"- ⚠️ degraded: {'; '.join(digest['degraded'])}")
    if digest.get("stale_sources"):
        lines.append(f"- ⚠️ stale: {', '.join(digest['stale_sources'])}")
    for f in g.get("monthly_flags") or []:
        lines.append(f"- monthly: {f}")
    c = digest.get("counts") or {}
    lines.append(f"- flows={c.get('flows')} attention={c.get('attention')} locks={c.get('locks')} open_tasks={c.get('open_tasks')}")
    if digest.get("locks"):
        lines.append("- 🔒 " + ", ".join(f"{l['flow']}({l['reason']})" for l in digest["locks"]))
    lines.append("")
    lines.append("| Flow | Sev | Flags | Row |")
    lines.append("|:--|:--|:--|:--|")
    rows = digest.get("rows") or {}
    for a in digest.get("attention") or []:
        lines.append(f"| {a['flow']} | {a['sev']} | {','.join(a['flags'])} | {rows.get(a['flow'], '')} |")
    lines.append("")
    lines.append("Healthy: " + (", ".join(digest.get("healthy") or []) or "-"))
    if digest.get("open_tasks"):
        lines.append("Tasks: " + "; ".join(f"{t['id']} {t['kind']} {t['flow']} p{t['prio']} {t['status']}" for t in digest["open_tasks"]))
    return "\n".join(lines) + "\n"


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="agent_bus.py")
    p.add_argument("--root-dir", default=None)
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--no-route", action="store_true")
    b.add_argument("--quiet", action="store_true")
    d = sub.add_parser("digest")
    d.add_argument("--format", choices=("md", "json"), default="md")
    d.add_argument("--allow-stale", action="store_true")
    c = sub.add_parser("card")
    c.add_argument("--flows", required=True)
    c.add_argument("--allow-stale", action="store_true")
    dt = sub.add_parser("detail")
    dt.add_argument("--flow", required=True)
    dt.add_argument("--section", required=True, choices=DETAIL_SECTIONS)
    dt.add_argument("--with-snapshot", action="store_true")
    ev = sub.add_parser("events")
    ev.add_argument("--since-hours", type=float, default=24.0)
    ev.add_argument("--min-severity", choices=tuple(SEVERITY_RANK), default="warn")
    ru = sub.add_parser("rollup")
    ru.add_argument("--days", type=int, default=30)
    lk = sub.add_parser("locks")
    lk.add_argument("--flow", default=None)
    lk.add_argument("--symbol", default=None)
    mf = sub.add_parser("manifests")
    mf.add_argument("--flows", default=None)
    mf.add_argument("--config-sha256", default=None)
    mf.add_argument("--max-age-hours", type=float, default=24.0)
    t = sub.add_parser("task")
    tsub = t.add_subparsers(dest="tcmd", required=True)
    tl = tsub.add_parser("list")
    tl.add_argument("--status", default="OPEN")
    tl.add_argument("--flow", default=None)
    ta = tsub.add_parser("add")
    ta.add_argument("--kind", required=True, choices=sorted(TASK_COMPLETION_KINDS))
    ta.add_argument("--flows", required=True)
    ta.add_argument("--title", required=True)
    ta.add_argument("--source", default="manual")
    ta.add_argument("--priority", type=int, default=None)
    ta.add_argument("--evidence", default="")
    ta.add_argument("--ttl-days", type=int, default=DEFAULT_TASK_TTL_DAYS)
    tc = tsub.add_parser("claim")
    tc.add_argument("--id", default=None)
    tc.add_argument("--kind", default=None)
    tc.add_argument("--agent", default=None)
    tco = tsub.add_parser("complete")
    tco.add_argument("--id", required=True)
    tco.add_argument("--journal-id", required=True)
    tco.add_argument("--note", default=None)
    tco.add_argument("--agent", default=None)
    tco.add_argument("--force", action="store_true")
    td = tsub.add_parser("dismiss")
    td.add_argument("--id", required=True)
    td.add_argument("--reason", required=True)
    td.add_argument("--agent", default=None)
    td.add_argument("--force", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    root = Path(args.root_dir).resolve() if args.root_dir else None
    try:
        if args.cmd == "build":
            res = build(root, route=not args.no_route)
            dg = res["digest"]
            if args.quiet:
                print(_dumps_compact({"ok": True, "counts": dg["counts"], "build": dg["build"], "degraded": dg["degraded"]}))
            else:
                print(render_digest_md(dg))
            return 0
        if args.cmd == "digest":
            dg = load_digest(root, allow_stale=args.allow_stale)
            print(render_digest_md(dg) if args.format == "md" else _dumps_compact(dg))
            return 0
        if args.cmd == "card":
            flows = [f.strip().upper() for f in args.flows.split(",") if f.strip()]
            print(_dumps_compact(load_cards(root, flows, allow_stale=args.allow_stale)))
            return 0
        if args.cmd == "detail":
            out = detail(root, args.flow, args.section, with_snapshot=args.with_snapshot)
            print(out if isinstance(out, str) else _dumps_compact(out))
            return 0
        if args.cmd == "events":
            if not math.isfinite(float(args.since_hours)) or float(args.since_hours) <= 0.0:
                raise BusError(f"--since-hours phải là số hữu hạn > 0 (nhận {args.since_hours!r}).")
            paths = BusPaths(root)
            cutoff = _utc_now() - timedelta(hours=args.since_hours)
            floor = SEVERITY_RANK[args.min_severity]
            rows = [
                e for e in _read_events(paths)
                if (ev_ts := _parse_ts(e.get("at_utc"))) is not None and ev_ts >= cutoff and SEVERITY_RANK.get(str(e.get("severity")), 1) >= floor
            ]
            print(_dumps_compact(rows))
            return 0
        if args.cmd == "rollup":
            if int(args.days) < 1:
                raise BusError(f"--days phải >= 1 (nhận {args.days!r}).")
            print(_dumps_compact(rollup(root, days=args.days)))
            return 0
        if args.cmd == "locks":
            print(_dumps_compact(find_blocking_locks(root, flow=args.flow, symbol=args.symbol) if (args.flow or args.symbol) else _load_json_file(BusPaths(root).locks, {"locks": []})))
            return 0
        if args.cmd == "manifests":
            if not math.isfinite(float(args.max_age_hours)) or float(args.max_age_hours) <= 0.0:
                raise BusError(f"--max-age-hours phải là số hữu hạn > 0 (nhận {args.max_age_hours!r}).")
            want_f = [f.strip().upper() for f in (args.flows or "").split(",") if f.strip()] or None
            if want_f or args.config_sha256:
                hit = find_cached_manifest(root, config_sha256=args.config_sha256, flows=want_f, max_age_hours=args.max_age_hours)
                print(_dumps_compact({"hit": hit}))
            else:
                print(_dumps_compact(index_manifests(root, write=False)))
            return 0
        if args.cmd == "task":
            if args.tcmd == "list":
                print(_dumps_compact(task_list(root, status=args.status, flow=args.flow)))
            elif args.tcmd == "add":
                ev = [x.strip() for x in args.evidence.split(",") if x.strip()]
                print(_dumps_compact(task_add(root, kind=args.kind, flows=[args.flows], title=args.title, source=args.source, priority=args.priority, evidence=ev, ttl_days=args.ttl_days)))
            elif args.tcmd == "claim":
                task = task_claim(root, task_id=args.id, kind=args.kind, agent=args.agent)
                print(_dumps_compact(task or {"status": "EMPTY"}))
            elif args.tcmd == "complete":
                print(_dumps_compact(task_complete(root, task_id=args.id, journal_id=args.journal_id, note=args.note, agent=args.agent, force=args.force)))
            elif args.tcmd == "dismiss":
                print(_dumps_compact(task_dismiss(root, task_id=args.id, reason=args.reason, agent=args.agent, force=args.force)))
            return 0
    except (BusError, rj.JournalError, TimeoutError) as exc:
        print(_dumps_compact({"ok": False, "error": type(exc).__name__, "message": str(exc)}), file=sys.stderr)
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
