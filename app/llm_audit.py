from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import math
import os
import re
import shutil
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

DEFAULT_MODEL = "gemini-4-carbon"
ROOT_DIR = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)
ALLOWED_PLAN_OVERRIDE_KEYS = {
    "base_min_pool_score",
    "weekend_min_pool_score",
    "avoid_zone_min_score",
    "enable_daily_anchor",
    "prev_ny_session_score",
    "london_session_score",
    "asia_session_score",
}
_BOOL_PLAN_OVERRIDE_KEYS = {"enable_daily_anchor"}
_DAILY_AUTO_LOCK = threading.Lock()
_MONTHLY_AUTO_LOCK = threading.Lock()
_DAILY_AUTO_ATTEMPTS: dict[str, int] = {}


def _settings_path(data_dir: Path | None = None) -> Path:
    base = data_dir if data_dir is not None else (ROOT_DIR / "data")
    return base / "llm_settings.json"


def _coerce_setting_bool(raw: Any, default: bool) -> bool:
    if raw is None:
        return default
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, int) and raw in (0, 1):
        return bool(raw)
    if isinstance(raw, str):
        s = raw.strip().lower()
        if s in ("true", "1", "yes", "on"):
            return True
        if s in ("false", "0", "no", "off"):
            return False
    return default


def _read_raw_llm_settings(data_dir: Path | None = None) -> dict[str, Any]:
    path = _settings_path(data_dir)
    stored: dict[str, Any] = {}
    if path.exists():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            stored = loaded if isinstance(loaded, dict) else {}
        except Exception:
            stored = {}

    if stored.get("provider") not in (None, "", "agy"):
        model = DEFAULT_MODEL
    else:
        model = str(stored.get("model") or DEFAULT_MODEL).strip()
    auto_monthly_cli = _coerce_setting_bool(stored.get("auto_monthly_cli"), True)
    last_auto_run_month = str(stored.get("last_auto_run_month") or "").strip()
    auto_daily_cli = _coerce_setting_bool(stored.get("auto_daily_cli"), True)
    last_auto_run_date = str(stored.get("last_auto_run_date") or "").strip()
    return {
        "provider": "agy",
        "model": model or DEFAULT_MODEL,
        "auto_monthly_cli": auto_monthly_cli,
        "last_auto_run_month": last_auto_run_month,
        "auto_daily_cli": auto_daily_cli,
        "last_auto_run_date": last_auto_run_date,
    }


def get_public_llm_settings(data_dir: Path | None = None) -> dict[str, Any]:
    raw = _read_raw_llm_settings(data_dir)
    return {
        "provider": "agy",
        "model": raw["model"],
        "ready": True,
        "auto_monthly_cli": raw["auto_monthly_cli"],
        "last_auto_run_month": raw["last_auto_run_month"],
        "auto_daily_cli": raw["auto_daily_cli"],
        "last_auto_run_date": raw["last_auto_run_date"],
    }


def save_llm_settings(
    *,
    model: str = "",
    auto_monthly_cli: bool | None = None,
    last_auto_run_month: str | None = None,
    auto_daily_cli: bool | None = None,
    last_auto_run_date: str | None = None,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    cur = _read_raw_llm_settings(data_dir)
    new_model = (model or "").strip() or cur["model"] or DEFAULT_MODEL
    new_auto = cur["auto_monthly_cli"] if auto_monthly_cli is None else _coerce_setting_bool(auto_monthly_cli, cur["auto_monthly_cli"])
    new_last = cur["last_auto_run_month"] if last_auto_run_month is None else str(last_auto_run_month).strip()
    new_auto_daily = cur["auto_daily_cli"] if auto_daily_cli is None else _coerce_setting_bool(auto_daily_cli, cur["auto_daily_cli"])
    new_last_daily = cur["last_auto_run_date"] if last_auto_run_date is None else str(last_auto_run_date).strip()
    path = _settings_path(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "provider": "agy",
        "model": new_model,
        "auto_monthly_cli": new_auto,
        "last_auto_run_month": new_last,
        "auto_daily_cli": new_auto_daily,
        "last_auto_run_date": new_last_daily,
    }
    _atomic_write_text(path, json.dumps(payload, indent=2, ensure_ascii=False))
    return get_public_llm_settings(data_dir)


def _strip_section_8(md_text: str) -> str:
    pattern = re.compile(r"\n+##\s*8\.\s+.*$", re.DOTALL)
    return pattern.sub("", md_text).rstrip()


def _call_agy(
    model: str,
    system_prompt: str,
    user_content: str,
    suffix_hint: str = "Xuất đúng Mục 8 theo yêu cầu.",
) -> str:
    agy_bin = shutil.which("agy") or shutil.which("agy.cmd") or shutil.which("agy.exe")
    if not agy_bin:
        raise ValueError("Không tìm thấy lệnh 'agy' trong PATH. Hãy cài Antigravity CLI và đăng nhập 'agy' trước.")

    cmd = [
        agy_bin,
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--print-timeout",
        "180s",
    ]
    model_name = (model or "").strip()
    if model_name:
        cmd.extend(["--model", model_name])

    prompt_text = f"{system_prompt}\n\n{user_content}\n\n{suffix_hint}"
    stdin_payload = (
        json.dumps(
            {
                "event": "user",
                "message": {"role": "user", "content": prompt_text},
            },
            ensure_ascii=False,
        )
        + "\n"
    )
    try:
        import tempfile

        with tempfile.TemporaryDirectory(prefix="monthly_audit_agy_") as tmp_cwd:
            proc = subprocess.run(
                cmd,
                input=stdin_payload,
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=195,
                cwd=tmp_cwd,
            )
    except FileNotFoundError as exc:
        raise ValueError("Không tìm thấy lệnh 'agy' trong PATH.") from exc
    except subprocess.TimeoutExpired as exc:
        raise ValueError("Lệnh 'agy' chạy quá thời gian (timeout 180s).") from exc

    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        raise ValueError(f"agy lỗi (exit {proc.returncode}): {err[:400]}")

    raw_out = (proc.stdout or "").strip()
    if not raw_out:
        raise ValueError("agy trả về chuỗi rỗng.")

    for line in raw_out.splitlines():
        stripped = line.strip()
        if not stripped or not stripped.startswith("{"):
            continue
        try:
            evt = json.loads(stripped)
        except Exception:
            continue
        if isinstance(evt, dict) and evt.get("event") == "result":
            res = evt.get("result")
            if isinstance(res, dict):
                if str(res.get("status") or "").strip().upper() == "ERROR":
                    err = str(res.get("error") or "unknown error").strip()
                    raise ValueError(f"agy lỗi: {err[:400]}")
                resp = res.get("response")
                if isinstance(resp, str) and resp.strip():
                    return resp.strip()

    try:
        parsed = json.loads(raw_out)
        if isinstance(parsed, dict):
            for key in ("response", "text", "content", "result", "output", "message"):
                val = parsed.get(key)
                if isinstance(val, str) and val.strip():
                    return val.strip()
    except Exception:
        pass
    return raw_out


def run_llm_monthly_analysis(
    *,
    root_dir: Path | None = None,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    root = root_dir if root_dir is not None else ROOT_DIR
    d_dir = data_dir if data_dir is not None else (root / "data")
    cfg = _read_raw_llm_settings(d_dir)

    reports_dir = root / "reports"
    latest_md_path = reports_dir / "monthly_strategy_audit_latest.md"
    if not latest_md_path.exists():
        return {"status": "error", "message": "Chưa có file reports/monthly_strategy_audit_latest.md."}

    prompt_path = root / "prompts" / "monthly_strategy_audit.md"
    prompt_text = prompt_path.read_text(encoding="utf-8") if prompt_path.exists() else ""
    base_md = _strip_section_8(latest_md_path.read_text(encoding="utf-8"))

    summary_path = d_dir / "tuning" / "monthly_audit_summary.json"
    summary_raw = summary_path.read_text(encoding="utf-8") if summary_path.exists() else "{}"

    system_prompt = (
        "Bạn là Kiến trúc sư Định lượng Trưởng (Head of Quantitative Strategy R&D) của RadarTrading. "
        "Chỉ xuất duy nhất mục Markdown bắt đầu bằng đúng tiêu đề: "
        "'## 8. Đánh giá Kiến trúc, Hiệu Chuẩn Nhóm 2 & Đề xuất Nâng cấp (Chờ Duyệt)'. "
        "Ở cuối mục ## 8, nếu có đề xuất hiệu chỉnh cấu hình an toàn (chỉ gồm `plan_overrides` cho `configs/symbol_plan_overrides.json` "
        "hoặc `flow_mode_changes` chuyển `live_mode` `true`/`false` cho các luồng đạt ngưỡng PROMOTE/DEMOTE), "
        "hãy xuất thêm đúng 1 block code ```json:radartrading_patch ... ``` theo mẫu:\n"
        '{"summary": "...", "plan_overrides": {"XAUUSDc": {"base_min_pool_score": 2.75}}, '
        '"flow_mode_changes": [{"symbol": "XAUUSDc", "flow_id": "X1", "live_mode": false, "reason": "..."}]}\n'
        "Nếu khuyến nghị giữ nguyên kiến trúc thì để plan_overrides={} và flow_mode_changes=[]. "
        "Tuân thủ chặt nguyên tắc 100% Read-Only, First-Principles SMC Gate và chống overfit trong hướng dẫn sau:\n\n"
        + prompt_text
    )
    user_content = (
        "Dưới đây là báo cáo kiểm toán 30 ngày mới nhất và JSON tóm tắt. "
        "Hãy phân tích theo 4 trụ cột và viết mục ## 8 bằng tiếng Việt ngắn gọn, rõ ràng, có số liệu cụ thể:\n\n"
        "### BÁO CÁO MARKDOWN (Mục 1–7)\n"
        f"{base_md}\n\n"
        "### SUMMARY JSON\n"
        f"{summary_raw[:18000]}"
    )

    sec8 = _call_agy(cfg["model"], system_prompt, user_content)

    if not sec8.lstrip().startswith("## 8."):
        sec8 = "## 8. Đánh giá Kiến trúc, Hiệu Chuẩn Nhóm 2 & Đề xuất Nâng cấp (Chờ Duyệt)\n\n" + sec8

    updated_md = f"{base_md}\n\n{sec8.strip()}\n"
    _atomic_write_text(latest_md_path, updated_md)

    month_files = sorted(reports_dir.glob("monthly_strategy_audit_[0-9][0-9][0-9][0-9]_[0-9][0-9].md"))
    if month_files:
        _atomic_write_text(month_files[-1], updated_md)

    return {
        "status": "ok",
        "provider": cfg["provider"],
        "model": cfg["model"],
        "message": f"Đã sinh Mục 8 bằng {cfg['provider']} ({cfg['model']}).",
    }


def run_llm_daily_analysis(
    *,
    root_dir: Path | None = None,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    root = root_dir if root_dir is not None else ROOT_DIR
    d_dir = data_dir if data_dir is not None else (root / "data")
    cfg = _read_raw_llm_settings(d_dir)

    reports_dir = root / "reports"
    parity_path = reports_dir / "parity_drift_latest.md"
    promo_path = reports_dir / "daily_flow_promotion_latest.md"
    digest_latest_path = d_dir / "agent_bus" / "digest_latest.json"
    digest_json_path = d_dir / "agent_bus" / "digest.json"
    digest_md_path = d_dir / "agent_bus" / "digest.md"
    recs_path = d_dir / "tuning" / "recommendations.json"

    sections: list[str] = []
    if digest_md_path.exists():
        sections.append("### AGENT BUS DIGEST\n" + digest_md_path.read_text(encoding="utf-8")[:8000])
    elif digest_latest_path.exists():
        sections.append("### AGENT BUS DIGEST (JSON)\n" + digest_latest_path.read_text(encoding="utf-8")[:8000])
    elif digest_json_path.exists():
        sections.append("### AGENT BUS DIGEST (JSON)\n" + digest_json_path.read_text(encoding="utf-8")[:8000])
    if parity_path.exists():
        sections.append("### PARITY DRIFT 24H\n" + parity_path.read_text(encoding="utf-8")[:10000])
    if promo_path.exists():
        sections.append("### CỔNG PAPER <-> LIVE (30D)\n" + promo_path.read_text(encoding="utf-8")[:8000])
    if recs_path.exists():
        sections.append("### TUNING RECOMMENDATIONS (JSON)\n" + recs_path.read_text(encoding="utf-8")[:12000])

    if not sections:
        return {
            "status": "error",
            "message": "Chưa có dữ liệu báo cáo Daily (hãy chạy CLI daily trước).",
        }

    prompt_path = root / "prompts" / "daily_ops_and_tuning.md"
    prompt_text = prompt_path.read_text(encoding="utf-8") if prompt_path.exists() else ""

    hcm_tz = timezone(timedelta(hours=7))
    now_label = datetime.now(hcm_tz).strftime("%Y-%m-%d %H:%M")

    system_prompt = (
        "Bạn là kỹ sư định lượng vận hành ca hàng ngày cho RadarTrading (chế độ CHỈ PHÂN TÍCH / READ-ONLY). "
        "KHÔNG thực thi hay giả định đã áp dụng lệnh update_smc_params.py, KHÔNG đổi live_mode/enabled. "
        "Hãy xuất đúng 1 mục Markdown bắt đầu bằng tiêu đề: "
        f"'## {now_label} (GMT+7) — Daily Parity 24h, SMC Tuning & Flow Gate (AI Review)' "
        "gồm tóm tắt Parity 24h, thẩm định định tính APPROVE/VETO từng ứng viên (hoặc nhận xét near-miss / suy thoái khi apply=[]), "
        "Change Attribution nếu có dữ liệu, và khuyến nghị cổng Paper <-> Live (chờ duyệt). "
        "Tuân thủ chặt hướng dẫn sau:\n\n"
        + prompt_text
    )
    user_content = (
        "Dưới đây là đầu ra CLI mới nhất của ca Daily. "
        "Hãy tổng hợp và thẩm định định tính ngắn gọn bằng tiếng Việt có số liệu cụ thể:\n\n"
        + "\n\n".join(sections)
    )

    body = _call_agy(
        cfg["model"],
        system_prompt,
        user_content,
        suffix_hint="Xuất đúng mục Markdown phân tích Daily Read-Only theo yêu cầu.",
    ).strip()

    header = f"## {now_label} (GMT+7) — Daily Parity 24h, SMC Tuning & Flow Gate (AI Review)"
    if not body.startswith("## "):
        body = f"{header}\n\n{body}"

    reports_dir.mkdir(parents=True, exist_ok=True)
    latest_path = reports_dir / "daily_ai_review_latest.md"
    _atomic_write_text(latest_path, body + "\n")

    journal_path = reports_dir / "tuning_journal.md"
    existing = journal_path.read_text(encoding="utf-8") if journal_path.exists() else ""
    sep = "\n\n" if existing.strip() else ""
    _atomic_write_text(journal_path, f"{existing.rstrip()}{sep}{body}\n")

    return {
        "status": "ok",
        "provider": cfg["provider"],
        "model": cfg["model"],
        "message": f"Đã sinh phân tích Daily AI bằng {cfg['provider']} ({cfg['model']}) và nối vào reports/tuning_journal.md.",
        "markdown": body,
        "latest_path": str(latest_path),
        "journal_path": str(journal_path),
    }


def run_daily_audit_pipeline_if_due(
    *,
    now_dt: datetime | None = None,
    root_dir: Path | None = None,
    data_dir: Path | None = None,
    max_attempts_per_day: int = 2,
) -> dict[str, Any]:
    hcm_tz = timezone(timedelta(hours=7))
    now_hcm = now_dt.astimezone(hcm_tz) if now_dt is not None else datetime.now(hcm_tz)
    cfg = _read_raw_llm_settings(data_dir)
    if not cfg["auto_daily_cli"]:
        return {"status": "skipped", "reason": "auto_disabled"}
    hm = (now_hcm.hour, now_hcm.minute)
    if hm < (4, 5) or hm >= (7, 0):
        return {"status": "skipped", "reason": "not_due"}
    date_tag = now_hcm.strftime("%Y-%m-%d")
    if cfg["last_auto_run_date"] == date_tag:
        return {"status": "skipped", "reason": "already_ran"}
    if not _DAILY_AUTO_LOCK.acquire(blocking=False):
        return {"status": "skipped", "reason": "already_running"}
    try:
        cap = max(1, int(max_attempts_per_day))
        attempts = _DAILY_AUTO_ATTEMPTS.get(date_tag, 0)
        if attempts >= cap:
            return {"status": "skipped", "reason": "max_attempts_reached", "date": date_tag}
        for old_key in [k for k in list(_DAILY_AUTO_ATTEMPTS) if k != date_tag]:
            _DAILY_AUTO_ATTEMPTS.pop(old_key, None)
        _DAILY_AUTO_ATTEMPTS[date_tag] = attempts + 1

        from scripts import run_daily_ops_cli

        rc = int(run_daily_ops_cli.main([]))
        if rc != 0:
            return {
                "status": "error",
                "date": date_tag,
                "cli_rc": rc,
                "message": f"Pipeline CLI Daily lỗi (exit {rc}).",
            }
        ai_res = run_llm_daily_analysis(root_dir=root_dir, data_dir=data_dir)
        if isinstance(ai_res, dict) and ai_res.get("status") == "ok":
            save_llm_settings(last_auto_run_date=date_tag, data_dir=data_dir)
        return {
            "status": ai_res.get("status", "ok") if isinstance(ai_res, dict) else "ok",
            "date": date_tag,
            "cli_rc": 0,
            "ai_result": ai_res,
        }
    finally:
        _DAILY_AUTO_LOCK.release()


def run_monthly_audit_pipeline_if_due(
    *,
    now_dt: datetime | None = None,
    root_dir: Path | None = None,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    hcm_tz = timezone(timedelta(hours=7))
    now_hcm = now_dt.astimezone(hcm_tz) if now_dt is not None else datetime.now(hcm_tz)
    cfg = _read_raw_llm_settings(data_dir)
    if not cfg["auto_monthly_cli"]:
        return {"status": "skipped", "reason": "auto_disabled"}
    if now_hcm.day != 1 or (now_hcm.hour, now_hcm.minute) < (9, 5):
        return {"status": "skipped", "reason": "not_due"}
    month_tag = now_hcm.strftime("%Y_%m")
    if cfg["last_auto_run_month"] == month_tag:
        return {"status": "skipped", "reason": "already_ran"}
    if not _MONTHLY_AUTO_LOCK.acquire(blocking=False):
        return {"status": "skipped", "reason": "already_running"}
    try:
        from scripts.monthly_strategy_audit import run_and_save_audit_report

        run_and_save_audit_report(days=30, root_dir=root_dir)
        try:
            from tools import agent_bus

            agent_bus.build(root=root_dir or ROOT_DIR, route=False, write=True)
        except Exception:
            pass
        ai_res = run_llm_monthly_analysis(root_dir=root_dir, data_dir=data_dir)
        if isinstance(ai_res, dict) and ai_res.get("status") == "ok":
            save_llm_settings(last_auto_run_month=month_tag, data_dir=data_dir)
        return {
            "status": ai_res.get("status", "ok") if isinstance(ai_res, dict) else "ok",
            "month": month_tag,
            "ai_result": ai_res,
        }
    finally:
        _MONTHLY_AUTO_LOCK.release()


def extract_patch_from_markdown(md_text: str) -> dict[str, Any] | None:
    if not md_text:
        return None
    m = re.search(r"```json:radartrading_patch\s*\r?\n(.*?)\r?\n\s*```", md_text, re.DOTALL | re.IGNORECASE)
    if not m:
        return None
    try:
        obj = json.loads(m.group(1).strip())
    except Exception:
        return None
    if not isinstance(obj, dict):
        return None
    return {
        "summary": str(obj.get("summary") or "").strip(),
        "plan_overrides": obj.get("plan_overrides") if isinstance(obj.get("plan_overrides"), dict) else {},
        "flow_mode_changes": obj.get("flow_mode_changes") if isinstance(obj.get("flow_mode_changes"), list) else [],
    }


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f"{target.name}.tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}")
    try:
        tmp.write_text(content, encoding="utf-8")
        last_err: OSError | None = None
        for attempt in range(6):
            try:
                os.replace(tmp, target)
                return
            except PermissionError as exc:
                last_err = exc
                time.sleep(0.015 * (attempt + 1))
        if last_err is not None:
            raise last_err
    finally:
        if tmp.exists():
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass


def _snapshot_flow_cfg_before_patch(
    fid: str,
    *,
    exp_mgr: Any,
    d_dir: Path,
    root: Path,
    seed_file: Path,
) -> tuple[dict[str, Any], str]:
    from dataclasses import asdict, is_dataclass

    resolved_sym = ""
    runners = getattr(exp_mgr, "runners", None) if exp_mgr is not None else None
    if isinstance(runners, dict) and fid in runners:
        rcfg = getattr(runners[fid], "config", None)
        if rcfg is not None and is_dataclass(rcfg):
            snap = asdict(rcfg)
            resolved_sym = str(snap.get("symbol") or "")
            return snap, resolved_sym

    try:
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, resolve_effective_flow_configs

        db_file = d_dir / "paper_trading.sqlite3"
        if db_file.exists():
            for cfg_item in resolve_effective_flow_configs(db_path=db_file, root_dir=root):
                if cfg_item.flow_id.upper() == fid:
                    snap = asdict(cfg_item)
                    return snap, str(cfg_item.symbol or "")
        if seed_file.exists():
            seed_obj = json.loads(seed_file.read_text(encoding="utf-8"))
            if isinstance(seed_obj, dict) and isinstance(seed_obj.get(fid), dict):
                snap = dict(seed_obj[fid])
                snap.setdefault("flow_id", fid)
                return snap, str(snap.get("symbol") or "")
        for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
            if base_cfg.flow_id.upper() == fid:
                snap = asdict(base_cfg)
                return snap, str(base_cfg.symbol or "")
    except Exception:
        pass
    return {}, resolved_sym


def apply_monthly_patch(
    patch: dict[str, Any],
    *,
    app_state: Any = None,
    root_dir: Path | None = None,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    root = root_dir if root_dir is not None else ROOT_DIR
    d_dir = data_dir if data_dir is not None else (root / "data")
    configs_dir = root / "configs"
    backups_dir = d_dir / "tuning" / "backups"
    backups_dir.mkdir(parents=True, exist_ok=True)
    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    applied_plan: dict[str, dict[str, Any]] = {}
    raw_plan = patch.get("plan_overrides")
    if isinstance(raw_plan, dict) and raw_plan:
        plan_file = configs_dir / "symbol_plan_overrides.json"
        existing_plan: dict[str, Any] = {}
        if plan_file.exists():
            shutil.copy2(plan_file, backups_dir / f"symbol_plan_overrides_{ts_tag}.json")
            try:
                loaded_plan = json.loads(plan_file.read_text(encoding="utf-8"))
                existing_plan = loaded_plan if isinstance(loaded_plan, dict) else {}
            except Exception:
                existing_plan = {}
        for sym, fields in raw_plan.items():
            if not isinstance(fields, dict):
                continue
            clean_fields: dict[str, Any] = {}
            for k, v in fields.items():
                if k not in ALLOWED_PLAN_OVERRIDE_KEYS:
                    continue
                if k in _BOOL_PLAN_OVERRIDE_KEYS:
                    if isinstance(v, bool):
                        clean_fields[k] = v
                else:
                    if isinstance(v, bool) or not isinstance(v, (int, float)):
                        continue
                    if not math.isfinite(float(v)):
                        continue
                    clean_fields[k] = v
            if not clean_fields:
                continue
            sym_cur = existing_plan.get(sym) if isinstance(existing_plan.get(sym), dict) else {}
            sym_cur.update(clean_fields)
            existing_plan[sym] = sym_cur
            applied_plan[sym] = clean_fields
        if applied_plan:
            _atomic_write_text(plan_file, json.dumps(existing_plan, indent=2, ensure_ascii=False))

    applied_flows: list[dict[str, Any]] = []
    skipped_flows: list[dict[str, Any]] = []
    raw_flows = patch.get("flow_mode_changes")
    if isinstance(raw_flows, list) and raw_flows:
        from app.config_ledger import append_config_ledger_entry
        from app.configs.symbol_profiles import SYMBOL_STRATEGY_PROFILES, core_slot_flow_id

        core_slot_lookup: dict[str, tuple[str, int]] = {}
        for sym_k, prof in SYMBOL_STRATEGY_PROFILES.items():
            core_slot_lookup[core_slot_flow_id(sym_k, 1).upper()] = (prof.symbol, 1)
            core_slot_lookup[core_slot_flow_id(sym_k, 2).upper()] = (prof.symbol, 2)

        auto_mgr = getattr(app_state, "smc_auto_engine", None) or getattr(app_state, "auto_manager", None) if app_state else None
        exp_mgr = getattr(app_state, "experimental_flows", None) if app_state else None
        seed_file = configs_dir / "flows_seed.json"
        seed_backed_up = False

        for item in raw_flows:
            if not isinstance(item, dict):
                continue
            fid = str(item.get("flow_id") or "").strip().upper()
            if not fid or "live_mode" not in item:
                continue
            raw_live = item["live_mode"]
            if not isinstance(raw_live, bool):
                skipped_flows.append({"flow_id": fid, "reason": "invalid_live_mode_type"})
                continue
            live_val = raw_live
            sym_hint = str(item.get("symbol") or "").strip()

            try:
                from tools.radartrading_ops.roster_ssot import check_open_positions_for_flow

                open_pos = check_open_positions_for_flow(fid, root_dir=root)
                if open_pos:
                    skipped_flows.append({"flow_id": fid, "reason": "open_position_lock", "open_count": len(open_pos)})
                    continue
            except Exception as exc:
                skipped_flows.append({"flow_id": fid, "reason": f"open_position_check_error:{type(exc).__name__}"})
                continue

            if live_val:
                try:
                    from tools import agent_bus

                    blocking = agent_bus.find_blocking_locks(root, flow=fid)
                    if blocking:
                        skipped_flows.append({"flow_id": fid, "reason": "parity_lock"})
                        continue
                except Exception as exc:
                    skipped_flows.append({"flow_id": fid, "reason": f"parity_lock_check_error:{type(exc).__name__}"})
                    continue

            before_cfg, detected_sym = _snapshot_flow_cfg_before_patch(
                fid,
                exp_mgr=exp_mgr,
                d_dir=d_dir,
                root=root,
                seed_file=seed_file,
            )
            runtime_applied = False
            resolved_sym = sym_hint or detected_sym or fid

            if fid in core_slot_lookup:
                target_sym, slot_num = core_slot_lookup[fid]
                resolved_sym = target_sym
                eng = auto_mgr.get_engine(target_sym) if auto_mgr is not None and hasattr(auto_mgr, "get_engine") else None
                if eng is not None:
                    if not before_cfg:
                        prev_live = getattr(eng, "l1_live_mode" if slot_num == 1 else "l2_live_mode", None)
                        if isinstance(prev_live, bool):
                            before_cfg = {"flow_id": fid, "symbol": resolved_sym, "live_mode": prev_live}
                    if slot_num == 1 and hasattr(eng, "set_l1_config"):
                        eng.set_l1_config(l1_live_mode=live_val)
                        runtime_applied = True
                    elif slot_num == 2 and hasattr(eng, "set_l2_config"):
                        eng.set_l2_config(l2_live_mode=live_val)
                        runtime_applied = True
                    elif hasattr(eng, "configure"):
                        kw = {"l1_live_mode": live_val} if slot_num == 1 else {"l2_live_mode": live_val}
                        eng.configure(**kw)
                        runtime_applied = True

            if exp_mgr is not None and hasattr(exp_mgr, "update_flow_config"):
                try:
                    snap = exp_mgr.update_flow_config(fid, live_mode=live_val)
                    if isinstance(snap, dict) and snap.get("symbol"):
                        resolved_sym = str(snap["symbol"])
                    runtime_applied = True
                except Exception:
                    pass

            if not runtime_applied:
                from dataclasses import asdict
                from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, resolve_effective_flow_configs
                from app.paper_store import PaperStore

                db_file = d_dir / "paper_trading.sqlite3"
                store = PaperStore(db_file)
                store.initialize()
                eff_cfgs = resolve_effective_flow_configs(db_path=db_file, root_dir=root)
                merged_cfg: dict[str, Any] | None = None
                for cfg_item in eff_cfgs:
                    if cfg_item.flow_id.upper() == fid:
                        merged_cfg = asdict(cfg_item)
                        resolved_sym = cfg_item.symbol
                        break
                if merged_cfg is None:
                    for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
                        if base_cfg.flow_id.upper() == fid:
                            merged_cfg = asdict(base_cfg)
                            resolved_sym = base_cfg.symbol
                            break
                if merged_cfg is None:
                    merged_cfg = dict(store.get_experimental_flow_configs().get(fid) or {})
                if not before_cfg and merged_cfg:
                    before_cfg = dict(merged_cfg)
                merged_cfg["flow_id"] = fid
                merged_cfg["live_mode"] = live_val
                store.save_experimental_flow_config(fid, merged_cfg)

                if fid in core_slot_lookup and store.has_symbol_auto_state(resolved_sym):
                    from dataclasses import replace as dc_replace

                    cur_st = store.get_auto_state(resolved_sym)
                    _, s_num = core_slot_lookup[fid]
                    if not before_cfg:
                        prev_st_live = getattr(cur_st, "l1_live_mode" if s_num == 1 else "l2_live_mode", None)
                        if isinstance(prev_st_live, bool):
                            before_cfg = {"flow_id": fid, "symbol": resolved_sym, "live_mode": prev_st_live}
                    next_st = (
                        dc_replace(cur_st, l1_live_mode=live_val)
                        if s_num == 1
                        else dc_replace(cur_st, l2_live_mode=live_val)
                    )
                    store.save_auto_state(next_st, symbol=resolved_sym)

            if seed_file.exists():
                try:
                    seed_obj = json.loads(seed_file.read_text(encoding="utf-8"))
                    if isinstance(seed_obj, dict) and isinstance(seed_obj.get(fid), dict):
                        if not before_cfg:
                            before_cfg = dict(seed_obj[fid])
                        if not seed_backed_up:
                            shutil.copy2(seed_file, backups_dir / f"flows_seed_{ts_tag}.json")
                            seed_backed_up = True
                        seed_obj[fid]["live_mode"] = live_val
                        _atomic_write_text(seed_file, json.dumps(seed_obj, indent=2, ensure_ascii=False))
                except Exception:
                    pass

            old_ledger_cfg = dict(before_cfg) if before_cfg else {"flow_id": fid, "symbol": resolved_sym, "live_mode": not live_val}
            old_ledger_cfg.setdefault("flow_id", fid)
            old_ledger_cfg.setdefault("symbol", resolved_sym)
            new_ledger_cfg = {**old_ledger_cfg, "flow_id": fid, "symbol": resolved_sym, "live_mode": live_val}
            try:
                append_config_ledger_entry(
                    flow_id=fid,
                    symbol=resolved_sym,
                    old_cfg=old_ledger_cfg,
                    new_cfg=new_ledger_cfg,
                    actor="monthly_audit_approve",
                    api_synced=runtime_applied,
                    data_dir_or_db=d_dir,
                )
            except Exception:
                pass

            applied_flows.append({"symbol": resolved_sym, "flow_id": fid, "live_mode": live_val})

    approval_record = {
        "approved_at_utc": datetime.now(timezone.utc).isoformat(),
        "summary": str(patch.get("summary") or "").strip(),
        "applied_plan_overrides": applied_plan,
        "applied_flow_mode_changes": applied_flows,
        "skipped_flow_mode_changes": skipped_flows,
    }
    approvals_log = d_dir / "tuning" / "monthly_approvals.jsonl"
    approvals_log.parent.mkdir(parents=True, exist_ok=True)
    with approvals_log.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(approval_record, ensure_ascii=False) + "\n")

    return {
        "ok": True,
        "applied_plan_overrides": applied_plan,
        "applied_flow_mode_changes": applied_flows,
        "skipped_flow_mode_changes": skipped_flows,
        "total_applied": len(applied_plan) + len(applied_flows),
    }
