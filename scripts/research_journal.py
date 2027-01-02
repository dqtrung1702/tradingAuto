from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

ROOT_DIR = Path(__file__).resolve().parents[1]
DEFAULT_JOURNAL_PATH = ROOT_DIR / "data" / "research" / "research_journal.jsonl"
DEFAULT_MD_PATH = ROOT_DIR / "reports" / "research_journal.md"
DEFAULT_FLOWS_SEED_PATH = ROOT_DIR / "configs" / "flows_seed.json"

VALID_KINDS: tuple[str, ...] = (
    "rnd",
    "deep_audit",
    "plateau",
    "walk_forward",
    "autopsy",
    "tournament",
    "ab_test",
    "rollback_test",
    "parity_investigation",
    "config_change",
)
VALID_VERDICTS: tuple[str, ...] = ("ADOPTED", "REJECTED", "INCONCLUSIVE", "IN_PROGRESS", "MONITOR")
ALL_FLOWS_TOKEN = "ALL"
NON_STRATEGY_KEYS: frozenset[str] = frozenset({"flow_id", "name", "db_path", "initial_balance", "enabled", "live_mode"})
SOURCE_EFFECTIVE_RUNTIME = "effective_runtime"
SOURCE_FLOWS_SEED = "flows_seed"
DRIFT_MATCH = "MATCH"
DRIFT_DRIFTED = "DRIFTED"
DRIFT_NO_SNAPSHOT = "NO_SNAPSHOT"
DRIFT_NO_ENTRY = "NO_ENTRY"
DRIFT_UNKNOWN_FLOW = "UNKNOWN_FLOW"
_MISSING = object()

ConfigResolver = Callable[[], tuple[dict[str, dict[str, Any]], str, list[str]]]


class JournalError(ValueError):
    pass


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _split_csv(raw: str | None) -> list[str]:
    if not raw:
        return []
    return [p.strip() for p in str(raw).split(",") if p.strip()]


def load_known_flows(seed_path: Path = DEFAULT_FLOWS_SEED_PATH) -> dict[str, str]:
    try:
        data = json.loads(Path(seed_path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise JournalError(f"Không đọc được danh sách luồng từ {seed_path}: {exc}") from exc
    if not isinstance(data, dict) or not data:
        raise JournalError(f"File {seed_path} không đúng định dạng dict flow_id -> cấu hình.")
    out: dict[str, str] = {}
    for flow_id, cfg in data.items():
        symbol = cfg.get("symbol") if isinstance(cfg, dict) else None
        out[str(flow_id).upper()] = str(symbol or "")
    return out


def normalize_flows(raw_flows: str | None, known: dict[str, str]) -> list[str]:
    items = [f.upper() for f in _split_csv(raw_flows)]
    if not items:
        raise JournalError("Bắt buộc khai báo --flows (ví dụ: X5,X7 hoặc ALL).")
    if ALL_FLOWS_TOKEN in items:
        if len(items) > 1:
            raise JournalError("--flows=ALL không được kết hợp với flow_id khác.")
        return [ALL_FLOWS_TOKEN]
    unknown = [f for f in items if f not in known]
    if unknown:
        raise JournalError(f"Flow không tồn tại trong configs/flows_seed.json: {', '.join(unknown)}")
    seen: list[str] = []
    for f in items:
        if f not in seen:
            seen.append(f)
    return seen


def _reject_json_constant(token: str) -> Any:
    raise JournalError(f"--metrics không được chứa hằng số phi chuẩn JSON: {token!r}.")


def parse_metrics(raw: str | None) -> dict[str, Any]:
    if raw is None or not str(raw).strip():
        return {}
    try:
        value = json.loads(raw, parse_constant=_reject_json_constant)
    except json.JSONDecodeError as exc:
        raise JournalError(f"--metrics phải là JSON object hợp lệ: {exc}") from exc
    if not isinstance(value, dict):
        raise JournalError("--metrics phải là JSON object (dict), ví dụ {\"baseline\": {...}, \"proposed\": {...}}.")
    return value


def validate_artifacts(raw: str | None, root_dir: Path = ROOT_DIR) -> list[str]:
    paths = _split_csv(raw)
    missing: list[str] = []
    for p in paths:
        candidate = Path(p)
        if not candidate.is_absolute():
            candidate = root_dir / candidate
        if not candidate.exists():
            missing.append(p)
    if missing:
        raise JournalError(f"Artifact không tồn tại: {', '.join(missing)}")
    return [p.replace("\\", "/") for p in paths]


def _git_commit(root_dir: Path = ROOT_DIR) -> str | None:
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(root_dir),
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    out = proc.stdout.strip()
    return out or None


def _json_normalize(value: Any) -> Any:
    return json.loads(json.dumps(value, ensure_ascii=False, sort_keys=True, default=str))


def strategy_view(config: dict[str, Any]) -> dict[str, Any]:
    return {k: config[k] for k in sorted(config) if k not in NON_STRATEGY_KEYS}


def strategy_hash(config: dict[str, Any]) -> str:
    payload = json.dumps(strategy_view(config), ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def diff_strategy_keys(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    a = strategy_view(old)
    b = strategy_view(new)
    return sorted(k for k in set(a) | set(b) if a.get(k, _MISSING) != b.get(k, _MISSING))


def resolve_effective_runtime_configs(
    root_dir: Path = ROOT_DIR,
    *,
    db_path: Path | None = None,
    config_paths: tuple[Path, ...] | None = None,
) -> tuple[dict[str, dict[str, Any]], str, list[str]]:
    from dataclasses import asdict

    if str(ROOT_DIR) not in sys.path:
        sys.path.insert(0, str(ROOT_DIR))
    from app.effective_config import resolve_effective_config_snapshot

    eff_root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
    if db_path is None and config_paths is None and eff_root == ROOT_DIR.resolve():
        snap = resolve_effective_config_snapshot()
    else:
        snap = resolve_effective_config_snapshot(
            db_path=db_path,
            root_dir=eff_root,
            config_paths=config_paths,
        )
    out = {f.flow_id.upper(): _json_normalize(asdict(f.config)) for f in snap.flows}
    return out, SOURCE_EFFECTIVE_RUNTIME, list(snap.degraded_reasons)


_ORIG_RESOLVE_EFFECTIVE_RUNTIME_CONFIGS = resolve_effective_runtime_configs


def resolve_seed_configs(seed_path: Path = DEFAULT_FLOWS_SEED_PATH) -> tuple[dict[str, dict[str, Any]], str, list[str]]:
    try:
        data = json.loads(Path(seed_path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise JournalError(f"Không đọc được {seed_path}: {exc}") from exc
    if not isinstance(data, dict):
        raise JournalError(f"File {seed_path} không đúng định dạng dict.")
    out = {str(k).upper(): _json_normalize(v) for k, v in data.items() if isinstance(v, dict)}
    return out, SOURCE_FLOWS_SEED, []


def load_current_configs(
    resolver: ConfigResolver | None = None,
    seed_path: Path = DEFAULT_FLOWS_SEED_PATH,
) -> tuple[dict[str, dict[str, Any]], str, list[str]]:
    if isinstance(resolver, (Path, str)):
        seed_path = Path(resolver)
        resolver = None
    try:
        if resolver is not None:
            configs, source, degraded = resolver()
        elif resolve_effective_runtime_configs is not _ORIG_RESOLVE_EFFECTIVE_RUNTIME_CONFIGS:
            configs, source, degraded = resolve_effective_runtime_configs()
        else:
            sp = Path(seed_path).resolve()
            if sp == DEFAULT_FLOWS_SEED_PATH.resolve():
                configs, source, degraded = resolve_effective_runtime_configs(ROOT_DIR)
            elif sp.parent.name.lower() == "configs":
                eff_root = sp.parent.parent
                configs, source, degraded = resolve_effective_runtime_configs(
                    eff_root,
                    db_path=eff_root / "data" / "paper_trading.sqlite3",
                    config_paths=(sp, sp.parent / "extra_flows_config.json"),
                )
            else:
                eff_root = sp.parent
                configs, source, degraded = resolve_effective_runtime_configs(
                    eff_root,
                    db_path=eff_root / "data" / "paper_trading.sqlite3",
                    config_paths=(sp,),
                )
        if configs:
            return configs, source, list(degraded)
        fallback_reason = "effective_runtime_empty"
    except Exception as exc:
        fallback_reason = f"effective_runtime_unavailable:{type(exc).__name__}:{exc}"
    configs, source, degraded = resolve_seed_configs(seed_path)
    return configs, source, [fallback_reason, *degraded]


def _entry_sort_epoch_us(entry: dict[str, Any]) -> int:
    ts = _parse_ts(entry.get("logged_at_utc"))
    if ts is None:
        return -10**18
    return int(round(ts.timestamp() * 1_000_000.0))


def latest_snapshot_for_flow(entries: list[dict[str, Any]], flow_id: str, verdicts: tuple[str, ...] | None = None) -> dict[str, Any] | None:
    key = flow_id.upper()
    ordered = sorted(
        enumerate(entries),
        key=lambda item: (_entry_sort_epoch_us(item[1]), item[0]),
        reverse=True,
    )
    for _idx, e in ordered:
        snap = e.get("config_snapshot") or {}
        if not isinstance(snap, dict) or key not in snap:
            continue
        if verdicts is not None and e.get("verdict") not in verdicts:
            continue
        return e
    return None


def capture_config(
    flows: list[str],
    *,
    prior_entries: list[dict[str, Any]] | None = None,
    resolver: ConfigResolver | None = None,
    seed_path: Path = DEFAULT_FLOWS_SEED_PATH,
) -> dict[str, Any]:
    configs, source, degraded = load_current_configs(resolver, seed_path)
    missing = [f for f in flows if f not in configs]
    if missing:
        raise JournalError(f"Không lấy được cấu hình hiệu lực cho flow: {', '.join(missing)} (nguồn {source}).")
    snapshot = {f: configs[f] for f in flows}
    before: dict[str, Any] = {}
    changed: dict[str, list[str]] = {}
    for f in flows:
        prev = latest_snapshot_for_flow(prior_entries or [], f)
        if prev is None:
            continue
        prev_cfg = prev["config_snapshot"][f]
        keys = diff_strategy_keys(prev_cfg, snapshot[f])
        if keys:
            before[f] = {"entry_id": prev.get("id"), "logged_at_utc": prev.get("logged_at_utc"), "values": {k: strategy_view(prev_cfg).get(k) for k in keys}}
            changed[f] = keys
    return {
        "config_source": source,
        "config_degraded_reasons": degraded,
        "config_hash": {f: strategy_hash(snapshot[f]) for f in flows},
        "config_snapshot": snapshot,
        "config_before": before,
        "config_changed_keys": changed,
    }


def compute_drift(
    entries: list[dict[str, Any]],
    current: dict[str, dict[str, Any]],
    flows: list[str] | None = None,
) -> list[dict[str, Any]]:
    targets = [f.upper() for f in flows] if flows else sorted(current)
    out: list[dict[str, Any]] = []
    for f in targets:
        row: dict[str, Any] = {"flow": f, "anchor_id": None, "anchor_verdict": None, "anchor_logged_at_utc": None, "changes": {}}
        if f not in current:
            row["status"] = DRIFT_UNKNOWN_FLOW
            out.append(row)
            continue
        row["current_hash"] = strategy_hash(current[f])
        anchor = latest_snapshot_for_flow(entries, f, ("ADOPTED",)) or latest_snapshot_for_flow(entries, f)
        if anchor is None:
            has_entry = any(
                (f in e_flows or ALL_FLOWS_TOKEN in e_flows)
                for e in entries
                for e_flows in ({str(x).upper() for x in e.get("flows") or []},)
            )
            row["status"] = DRIFT_NO_SNAPSHOT if has_entry else DRIFT_NO_ENTRY
            out.append(row)
            continue
        old = anchor["config_snapshot"][f]
        keys = diff_strategy_keys(old, current[f])
        row.update(
            {
                "anchor_id": anchor.get("id"),
                "anchor_verdict": anchor.get("verdict"),
                "anchor_logged_at_utc": anchor.get("logged_at_utc"),
                "anchor_hash": strategy_hash(old),
                "status": DRIFT_DRIFTED if keys else DRIFT_MATCH,
                "changes": {k: {"journal": strategy_view(old).get(k), "current": strategy_view(current[f]).get(k)} for k in keys},
            }
        )
        out.append(row)
    return out


def render_drift_md(rows: list[dict[str, Any]], source: str, degraded: list[str]) -> str:
    counts: dict[str, int] = {}
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    summary = " | ".join(f"{k}={v}" for k, v in sorted(counts.items()))
    out = [f"# KIỂM TRA LỆCH CẤU HÌNH vs NHẬT KÝ R&D (nguồn hiện hành: `{source}`)", f"- Tổng hợp: {summary or '-'}"]
    if degraded:
        out.append(f"> ⚠️ Cấu hình hiện hành degraded: {'; '.join(degraded)}")
    out.append("")
    out.append("| Flow | Trạng thái | Mục neo (verdict @UTC) | Khóa lệch: nhật ký → hiện hành |")
    out.append("|:---:|:---:|:---|:---|")
    for r in rows:
        anchor = f"`{r['anchor_id']}` ({r['anchor_verdict']} @{str(r['anchor_logged_at_utc'])[:16]})" if r.get("anchor_id") else "-"
        changes = "; ".join(f"`{k}`: {v['journal']} → {v['current']}" for k, v in r["changes"].items()) or "-"
        out.append(f"| {r['flow']} | {r['status']} | {anchor} | {changes} |")
    return "\n".join(out) + "\n"


def _cmd_drift(args: argparse.Namespace) -> int:
    entries, bad = load_entries(Path(args.journal))
    current, source, degraded = load_current_configs(seed_path=Path(args.flows_seed))
    rows = compute_drift(entries, current, [f.upper() for f in _split_csv(args.flows)] or None)
    if args.format == "json":
        print(json.dumps({"config_source": source, "config_degraded_reasons": degraded, "bad_lines": bad, "rows": rows}, ensure_ascii=False, indent=2))
    else:
        print(render_drift_md(rows, source, degraded))
    if args.strict and any(r["status"] == DRIFT_DRIFTED for r in rows):
        return 3
    return 0


def build_entry(
    *,
    kind: str,
    flows: list[str],
    known: dict[str, str],
    title: str,
    hypothesis: str,
    verdict: str,
    summary: str,
    params_tested: str = "",
    params_proven: str = "",
    applied: bool = False,
    metrics: dict[str, Any] | None = None,
    artifacts: list[str] | None = None,
    review_after_days: int = 14,
    author: str = "ai",
    now: datetime | None = None,
    git_commit: str | None = None,
    config_capture: dict[str, Any] | None = None,
) -> dict[str, Any]:
    kind_n = str(kind or "").strip().lower()
    if kind_n not in VALID_KINDS:
        raise JournalError(f"--kind không hợp lệ: {kind!r}. Chọn một trong {', '.join(VALID_KINDS)}.")
    verdict_n = str(verdict or "").strip().upper()
    if verdict_n not in VALID_VERDICTS:
        raise JournalError(f"--verdict không hợp lệ: {verdict!r}. Chọn một trong {', '.join(VALID_VERDICTS)}.")
    for field_name, value in (("title", title), ("hypothesis", hypothesis), ("summary", summary)):
        if not str(value or "").strip():
            raise JournalError(f"Bắt buộc khai báo --{field_name}.")
    if isinstance(review_after_days, bool) or review_after_days < 0:
        raise JournalError("--review-after-days phải >= 0.")
    if applied and verdict_n != "ADOPTED":
        raise JournalError("--applied chỉ hợp lệ khi --verdict=ADOPTED.")
    if verdict_n == "ADOPTED" and not str(params_proven or "").strip():
        raise JournalError("Phán quyết ADOPTED bắt buộc khai báo --params-proven.")
    raw_ts = now or _utc_now()
    ts = raw_ts.replace(tzinfo=timezone.utc) if raw_ts.tzinfo is None else raw_ts.astimezone(timezone.utc)
    symbols = sorted({known.get(f, "") for f in flows if f != ALL_FLOWS_TOKEN and known.get(f)})
    capture = config_capture or {}
    return {
        "id": f"rj_{ts.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}",
        "logged_at_utc": ts.isoformat(),
        "kind": kind_n,
        "flows": flows,
        "symbols": symbols,
        "title": title.strip(),
        "hypothesis": hypothesis.strip(),
        "params_tested": str(params_tested or "").strip(),
        "params_proven": str(params_proven or "").strip(),
        "verdict": verdict_n,
        "applied": bool(applied),
        "metrics": metrics or {},
        "artifacts": artifacts or [],
        "summary": summary.strip(),
        "review_after_utc": (ts + timedelta(days=int(review_after_days))).isoformat(),
        "author": str(author or "ai").strip(),
        "git_commit": git_commit,
        "config_source": capture.get("config_source"),
        "config_degraded_reasons": list(capture.get("config_degraded_reasons") or []),
        "config_hash": dict(capture.get("config_hash") or {}),
        "config_snapshot": dict(capture.get("config_snapshot") or {}),
        "config_before": dict(capture.get("config_before") or {}),
        "config_changed_keys": dict(capture.get("config_changed_keys") or {}),
    }


def render_entry_md(entry: dict[str, Any]) -> str:
    flows = ", ".join(entry.get("flows") or [])
    lines = [
        f"## {entry['logged_at_utc'][:16].replace('T', ' ')} UTC — [{entry['kind']}] {entry['title']} ({flows}) — `{entry['verdict']}`",
        f"- ID: `{entry['id']}` | Applied: `{entry['applied']}` | Commit: `{entry.get('git_commit') or '-'}` | Review sau: `{entry['review_after_utc'][:10]}`",
        f"- Giả thuyết: {entry['hypothesis']}",
    ]
    if entry.get("params_tested"):
        lines.append(f"- Tham số kiểm định: `{entry['params_tested']}`")
    if entry.get("params_proven"):
        lines.append(f"- Tham số được chứng minh: `{entry['params_proven']}`")
    if entry.get("metrics"):
        lines.append(f"- Số liệu: `{json.dumps(entry['metrics'], ensure_ascii=False)}`")
    if entry.get("artifacts"):
        lines.append("- Artifacts: " + ", ".join(f"`{a}`" for a in entry["artifacts"]))
    lines.append(f"- Kết luận: {entry['summary']}")
    if entry.get("config_hash"):
        hashes = ", ".join(f"{k}=`{v}`" for k, v in sorted(entry["config_hash"].items()))
        lines.append(f"- Cấu hình chốt ({entry.get('config_source') or '-'}): {hashes}")
    if entry.get("config_changed_keys"):
        changed = "; ".join(f"{k}: {', '.join(v)}" for k, v in sorted(entry["config_changed_keys"].items()) if v)
        if changed:
            lines.append(f"- Khóa thay đổi so với snapshot trước: {changed}")
    return "\n".join(lines) + "\n\n"


def append_entry(entry: dict[str, Any], journal_path: Path = DEFAULT_JOURNAL_PATH, md_path: Path = DEFAULT_MD_PATH) -> None:
    if str(ROOT_DIR) not in sys.path:
        sys.path.insert(0, str(ROOT_DIR))
    from tools.radartrading_ops.file_io import _AtomicFileLock

    journal_path = Path(journal_path)
    md_path = Path(md_path)
    journal_path.parent.mkdir(parents=True, exist_ok=True)
    md_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = journal_path.with_suffix(journal_path.suffix + ".lock")
    with _AtomicFileLock(lock_path):
        need_nl = False
        if journal_path.exists() and journal_path.stat().st_size > 0:
            with journal_path.open("rb") as rfh:
                rfh.seek(-1, os.SEEK_END)
                need_nl = rfh.read(1) != b"\n"
        with journal_path.open("a", encoding="utf-8") as fh:
            if need_nl:
                fh.write("\n")
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
        if not md_path.exists():
            md_path.write_text("# NHẬT KÝ R&D & KIỂM ĐỊNH SÂU — RADARTRADING\n\n", encoding="utf-8")
        with md_path.open("a", encoding="utf-8") as fh:
            fh.write(render_entry_md(entry))


def load_entries(journal_path: Path = DEFAULT_JOURNAL_PATH) -> tuple[list[dict[str, Any]], int]:
    journal_path = Path(journal_path)
    if not journal_path.exists():
        return [], 0
    entries: list[dict[str, Any]] = []
    bad = 0
    for line in journal_path.read_text(encoding="utf-8", errors="replace").splitlines():
        txt = line.strip()
        if not txt:
            continue
        try:
            obj = json.loads(txt)
        except json.JSONDecodeError:
            bad += 1
            continue
        if isinstance(obj, dict) and obj.get("logged_at_utc") and isinstance(obj.get("flows"), list):
            entries.append(obj)
        else:
            bad += 1
    return entries, bad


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


def _normalize_utc_ref(now: datetime | None) -> datetime:
    if now is None:
        return _utc_now()
    if now.tzinfo is None:
        return now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc)


def query_entries(
    entries: list[dict[str, Any]],
    *,
    flows: list[str] | None = None,
    days: int | None = 30,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    ref = _normalize_utc_ref(now)
    wanted = {f.upper() for f in (flows or [])}
    out: list[dict[str, Any]] = []
    for e in entries:
        ts = _parse_ts(e.get("logged_at_utc"))
        if ts is None:
            continue
        if days is not None and ts < ref - timedelta(days=int(days)):
            continue
        e_flows = {str(f).upper() for f in e.get("flows") or []}
        if wanted and not (e_flows & wanted or ALL_FLOWS_TOKEN in e_flows):
            continue
        out.append(e)
    out.sort(key=_entry_sort_epoch_us, reverse=True)
    return out


def summarize_by_flow(entries: list[dict[str, Any]], now: datetime | None = None) -> dict[str, dict[str, Any]]:
    ref = _normalize_utc_ref(now)
    summary: dict[str, dict[str, Any]] = {}
    for e in sorted(entries, key=_entry_sort_epoch_us, reverse=True):
        for f in e.get("flows") or []:
            key = str(f).upper()
            slot = summary.setdefault(
                key,
                {"last_logged_at_utc": None, "last_kind": None, "last_verdict": None, "count": 0, "open_items": 0, "review_due": 0},
            )
            slot["count"] += 1
            if slot["last_logged_at_utc"] is None:
                slot["last_logged_at_utc"] = e.get("logged_at_utc")
                slot["last_kind"] = e.get("kind")
                slot["last_verdict"] = e.get("verdict")
                slot["last_title"] = e.get("title")
                slot["last_params_proven"] = e.get("params_proven")
            if e.get("verdict") == "IN_PROGRESS":
                slot["open_items"] += 1
            review_ts = _parse_ts(e.get("review_after_utc"))
            if e.get("verdict") in ("ADOPTED", "MONITOR") and review_ts is not None and review_ts <= ref:
                slot["review_due"] += 1
    return summary


def render_query_md(entries: list[dict[str, Any]], days: int | None, bad_lines: int, now: datetime | None = None) -> str:
    window = f"{days} ngày" if days is not None else "toàn bộ"
    out = [f"# NHẬT KÝ R&D ({window}) — {len(entries)} mục"]
    if bad_lines:
        out.append(f"> ⚠️ Bỏ qua {bad_lines} dòng JSONL lỗi định dạng.")
    if not entries:
        out.append("_Không có mục R&D nào trong cửa sổ._")
        return "\n".join(out) + "\n"
    out.append("")
    out.append("| Flow | Lần cuối (UTC) | Loại | Phán quyết | Tham số chứng minh | Số mục | IN_PROGRESS | Đến hạn review |")
    out.append("|:---:|:---:|:---:|:---:|:---|:---:|:---:|:---:|")
    for flow, s in sorted(summarize_by_flow(entries, now=now).items()):
        out.append(
            f"| {flow} | {str(s['last_logged_at_utc'])[:16]} | {s['last_kind']} | {s['last_verdict']} | "
            f"{s.get('last_params_proven') or '-'} | {s['count']} | {s['open_items']} | {s['review_due']} |"
        )
    out.append("")
    for e in entries:
        out.append(render_entry_md(e).rstrip("\n"))
        out.append("")
    return "\n".join(out) + "\n"


def _infer_workspace_root(seed_path: Path, journal_path: Path) -> Path:
    sp = Path(seed_path).resolve()
    if sp.parent.name.lower() == "configs":
        return sp.parent.parent
    jp = Path(journal_path).resolve()
    if jp.parent.name.lower() == "research" and jp.parent.parent.name.lower() == "data":
        return jp.parent.parent.parent
    return ROOT_DIR


def _cmd_add(args: argparse.Namespace) -> int:
    seed_p = Path(args.flows_seed)
    journal_p = Path(args.journal)
    eff_root = _infer_workspace_root(seed_p, journal_p)
    known = load_known_flows(seed_p)
    flows = normalize_flows(args.flows, known)
    capture: dict[str, Any] = {}
    if not args.no_config_snapshot:
        target_flows = sorted(known) if flows == [ALL_FLOWS_TOKEN] else flows
        prior, _ = load_entries(journal_p)
        capture = capture_config(target_flows, prior_entries=prior, seed_path=seed_p)
    entry = build_entry(
        kind=args.kind,
        flows=flows,
        known=known,
        title=args.title,
        hypothesis=args.hypothesis,
        verdict=args.verdict,
        summary=args.summary,
        params_tested=args.params_tested or "",
        params_proven=args.params_proven or "",
        applied=bool(args.applied),
        metrics=parse_metrics(args.metrics),
        artifacts=validate_artifacts(args.artifacts, root_dir=eff_root),
        review_after_days=int(args.review_after_days),
        author=args.author,
        git_commit=_git_commit(root_dir=eff_root),
        config_capture=capture,
    )
    append_entry(entry, journal_p, Path(args.md))
    print(
        json.dumps(
            {
                "ok": True,
                "id": entry["id"],
                "flows": entry["flows"],
                "verdict": entry["verdict"],
                "config_source": entry["config_source"],
                "config_hash": entry["config_hash"],
                "config_changed_keys": entry["config_changed_keys"],
            },
            ensure_ascii=False,
        )
    )
    return 0


def _cmd_query(args: argparse.Namespace) -> int:
    entries, bad = load_entries(Path(args.journal))
    flows = [f.upper() for f in _split_csv(args.flows)]
    days = None if int(args.days) <= 0 else int(args.days)
    picked = query_entries(entries, flows=flows, days=days)
    if args.format == "json":
        payload = {"window_days": days, "bad_lines": bad, "count": len(picked), "by_flow": summarize_by_flow(picked), "entries": picked}
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(render_query_md(picked, days, bad))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Nhật ký R&D / kiểm định sâu / plateau phục vụ Daily Ops & Monthly Audit.")
    parser.add_argument("--journal", default=str(DEFAULT_JOURNAL_PATH))
    parser.add_argument("--md", default=str(DEFAULT_MD_PATH))
    parser.add_argument("--flows-seed", default=str(DEFAULT_FLOWS_SEED_PATH))
    sub = parser.add_subparsers(dest="command", required=True)

    add = sub.add_parser("add")
    add.add_argument("--kind", required=True, choices=VALID_KINDS)
    add.add_argument("--flows", required=True)
    add.add_argument("--title", required=True)
    add.add_argument("--hypothesis", required=True)
    add.add_argument("--verdict", required=True, choices=VALID_VERDICTS)
    add.add_argument("--summary", required=True)
    add.add_argument("--params-tested", default="")
    add.add_argument("--params-proven", default="")
    add.add_argument("--applied", action="store_true")
    add.add_argument("--metrics", default=None)
    add.add_argument("--artifacts", default=None)
    add.add_argument("--review-after-days", type=int, default=14)
    add.add_argument("--author", default="ai")
    add.add_argument("--no-config-snapshot", action="store_true")
    add.set_defaults(func=_cmd_add)

    query = sub.add_parser("query")
    query.add_argument("--flows", default="")
    query.add_argument("--days", type=int, default=30)
    query.add_argument("--format", choices=("md", "json"), default="md")
    query.set_defaults(func=_cmd_query)

    drift = sub.add_parser("drift")
    drift.add_argument("--flows", default="")
    drift.add_argument("--format", choices=("md", "json"), default="md")
    drift.add_argument("--strict", action="store_true")
    drift.set_defaults(func=_cmd_drift)
    return parser


def main(argv: list[str] | None = None) -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except (OSError, ValueError):
                pass
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except JournalError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
