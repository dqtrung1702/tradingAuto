"""App 2 Độc Lập: RadarQuant Studio — Trung tâm Tự động hóa Định lượng, Khiên Tin Đỏ & Kiểm toán Chiến lược.

Tính năng độc lập 100% (không cần AI bên ngoài, có thể cài cùng máy hoặc trên máy tính khác nối về VPS chạy Core):
  1. Lịch tự động 3 phiên/ngày (`06:30, 13:30, 18:30 GMT+7`): Quét lịch Tin Đỏ quốc tế + Trích xuất 78+ mốc Key Liquidity
     D1/W1/M1/Session -> Đẩy trực tiếp sang `RadarTrading Core` qua Bridge API (`/api/bridge/liquidity-map`).
  2. Lịch tự động hàng ngày (`04:00 GMT+7`): Quét dữ liệu 14 ngày cho cả Luồng 1 + Luồng 2 Hybrid, kiểm định 7 cổng cứng
     -> Đẩy tham số đạt chuẩn sang `RadarTrading Core` qua `/api/bridge/smc-params`.
  3. Lịch tự động hàng tháng (`09:00 GMT+7` ngày `01`): Kiểm toán hiệu suất thực chiến 30 ngày & Xuất cờ cảnh báo R&D.
  4. Giao diện Dashboard hiện đại + Khay hệ thống Windows (System Tray).
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import html
import json
import logging
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

import pandas as pd
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import uvicorn

from desktop_suite.desktop_common import (  # noqa: E402
    center_and_front_tk,
    create_tray_icon_image,
    ensure_stdio_for_windowed_exe,
    find_free_port,
    is_port_open,
    load_json_config,
    open_native_app_window,
    resolve_app_root,
    resolve_bundle_root,
    save_json_config,
)

APP_ROOT = resolve_app_root()
ensure_stdio_for_windowed_exe(APP_ROOT / "logs" / "quant_studio.log")
BUNDLE_ROOT = resolve_bundle_root()
for _p in (APP_ROOT, BUNDLE_ROOT, APP_ROOT / "scripts", BUNDLE_ROOT / "scripts"):
    if str(_p) not in sys.path and _p.exists():
        sys.path.insert(0, str(_p))
from app.ohlcv_store import ParquetOHLCVStore  # noqa: E402
from desktop_suite.econ_calendar import fetch_and_update_events  # noqa: E402
from scripts.build_daily_liquidity_map import LIVE_SYMBOLS, extract_symbol_map  # noqa: E402

HCM = ZoneInfo("Asia/Ho_Chi_Minh")
logger = logging.getLogger("RadarQuantStudio")

DEFAULT_QUANT_CONFIG: dict[str, Any] = {
    "core_url": "http://127.0.0.1:8000",
    "bridge_api_key": "",
    "enable_session_map": True,
    "session_hours_vn": [6, 13, 18],
    "session_minute_vn": 30,
    "enable_daily_tuning": True,
    "tuning_hour_vn": 4,
    "tuning_minute_vn": 0,
    "auto_apply_tuning": True,
    "enable_monthly_audit": True,
    "audit_day": 1,
    "audit_hour_vn": 9,
}


class QuantEngineState:
    def __init__(self, root_dir: Path) -> None:
        self.root_dir = root_dir
        self.data_dir = root_dir / "data"
        self.reports_dir = root_dir / "reports"
        self.config_path = self.data_dir / "quant_studio_config.json"
        self.config = load_json_config(self.config_path, DEFAULT_QUANT_CONFIG)
        self.logs: list[str] = []
        self.running_job: str | None = None
        self.last_runs: dict[str, str] = {
            "session_map": "Chưa chạy trong phiên này",
            "daily_tuning": "Chưa chạy trong phiên này",
            "monthly_audit": "Chưa chạy trong phiên này",
        }
        self._fired_slots: set[str] = set()
        self._lock = threading.Lock()
        self.stop_event = threading.Event()

    def log(self, msg: str) -> None:
        stamp = datetime.now(HCM).strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{stamp}] {msg}"
        logger.info(msg)
        with self._lock:
            self.logs.append(line)
            if len(self.logs) > 250:
                self.logs = self.logs[-250:]

    def save_config(self, updates: dict[str, Any]) -> None:
        with self._lock:
            self.config.update(updates)
            save_json_config(self.config_path, self.config)
        self.log("Đã lưu cấu hình kết nối & lịch trình RadarQuant Studio.")

    def _bridge_headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        key = str(self.config.get("bridge_api_key") or "").strip()
        if key:
            headers["X-Bridge-Key"] = key
        return headers

    def bridge_get(self, path: str, timeout: int = 8) -> dict[str, Any]:
        base = str(self.config.get("core_url") or "http://127.0.0.1:8000").rstrip("/")
        req = urllib.request.Request(f"{base}{path}", headers=self._bridge_headers(), method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def bridge_post(self, path: str, payload: dict[str, Any], timeout: int = 10) -> dict[str, Any]:
        base = str(self.config.get("core_url") or "http://127.0.0.1:8000").rstrip("/")
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(f"{base}{path}", data=body, headers=self._bridge_headers(), method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def check_core_connection(self) -> dict[str, Any]:
        try:
            st = self.bridge_get("/api/bridge/status", timeout=4)
            return {"connected": True, "core": st}
        except Exception as exc:
            return {"connected": False, "error": str(exc)}

    def _fetch_frames_for_symbol(self, symbol: str, tf_counts: dict[str, int]) -> dict[str, pd.DataFrame]:
        """Ưu tiên kéo nến mới nhất từ RadarTrading Core qua Bridge API (hỗ trợ chạy khác máy/VPS),
        sau đó fallback về kho Parquet cục bộ."""
        live_store = ParquetOHLCVStore(str(self.data_dir / "ohlcv"))
        tuning_store = ParquetOHLCVStore(str(self.data_dir / "tuning" / "ohlcv"))
        frames: dict[str, pd.DataFrame] = {}
        key = symbol.strip().upper()

        for tf, cnt in tf_counts.items():
            df = pd.DataFrame()
            try:
                qs = urllib.parse.urlencode({"symbol": symbol, "tf": tf, "limit": cnt})
                res = self.bridge_get(f"/api/bridge/export-ohlcv?{qs}", timeout=8)
                bars = res.get("bars") or []
                if bars:
                    df = pd.DataFrame(bars)
                    df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
                    try:
                        live_store.save_frame(tf, key, df)
                    except Exception:
                        pass
            except Exception:
                df = pd.DataFrame()

            if df is None or df.empty:
                df = live_store.load_frame(tf, key)
            if df is None or df.empty:
                df = tuning_store.load_frame(tf, key)
            frames[tf] = df if df is not None else pd.DataFrame()
        return frames

    # ------------------------------------------------------------------ JOB 1: SESSION LIQUIDITY MAP & NEWS SHIELD
    def run_session_liquidity_job(self) -> dict[str, Any]:
        if self.running_job:
            return {"ok": False, "message": f"Đang bận chạy tác vụ: {self.running_job}"}
        self.running_job = "session_map"
        try:
            self.log("🚀 [Tầng 1] Bắt đầu cập nhật Lịch Tin Đỏ & Bản đồ Key Liquidity đầu phiên...")
            ev_info = fetch_and_update_events(self.data_dir)
            self.log(
                f"📅 Nguồn lịch ({ev_info.get('source')}): "
                f"{len(ev_info.get('news_blackout_windows', []))} cửa sổ Tin Đỏ, "
                f"{len(ev_info.get('thin_liquidity_windows', []))} phiên nghỉ lễ."
            )

            tf_counts = {"1M": 14, "1w": 28, "1d": 75, "4h": 150, "1h": 420}
            symbols_data: dict[str, Any] = {}
            total_levels = 0
            for sym in LIVE_SYMBOLS:
                frames = self._fetch_frames_for_symbol(sym, tf_counts)
                smap = extract_symbol_map(sym, frames)
                symbols_data[sym] = smap
                total_levels += len(smap.get("key_levels", []))

            map_payload = {
                "schema_version": 1,
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "macro_summary": ev_info.get("macro_summary", ""),
                "news_blackout_windows": ev_info.get("news_blackout_windows", []),
                "thin_liquidity_windows": ev_info.get("thin_liquidity_windows", []),
                "symbols": symbols_data,
            }

            local_map = self.data_dir / "daily_liquidity_map.json"
            local_map.parent.mkdir(parents=True, exist_ok=True)
            try:
                from app.liquidity_context import load_liquidity_map, merge_preserving_manual_plan, reset_liquidity_map_cache

                existing_map = load_liquidity_map(local_map, force=True) if local_map.exists() else {}
                final_payload = merge_preserving_manual_plan(existing_map, map_payload)
            except Exception:
                final_payload = map_payload

            tmp_map = local_map.with_suffix(".json.tmp")
            tmp_map.write_text(json.dumps(final_payload, indent=2, ensure_ascii=False), encoding="utf-8")
            tmp_map.replace(local_map)
            try:
                reset_liquidity_map_cache()
            except Exception:
                pass

            pushed_remote = False
            try:
                self.bridge_post("/api/bridge/liquidity-map", final_payload, timeout=8)
                pushed_remote = True
                self.log(f"✅ Đã đẩy nóng Bản đồ ({total_levels} mốc tự động + giữ nguyên ghim thủ công) sang RadarTrading Core!")
            except Exception as exc:
                self.log(f"ℹ️ Đã lưu Bản đồ cục bộ ({total_levels} mốc). Core Bridge phản hồi: {exc}")

            self.last_runs["session_map"] = datetime.now(HCM).strftime("%Y-%m-%d %H:%M:%S")
            return {"ok": True, "total_levels": total_levels, "pushed_to_core": pushed_remote}
        except Exception as exc:
            self.log(f"❌ Lỗi cập nhật Bản đồ đầu phiên: {exc}")
            return {"ok": False, "message": str(exc)}
        finally:
            self.running_job = None

    # ------------------------------------------------------------------ JOB 2: DAILY 14D PARAMETER TUNING (L1 + L2)
    def run_daily_tuning_job(self) -> dict[str, Any]:
        if self.running_job:
            return {"ok": False, "message": f"Đang bận chạy tác vụ: {self.running_job}"}
        self.running_job = "daily_tuning"
        try:
            self.log("🔬 [Tầng 2] Bắt đầu Pipeline Tinh chỉnh Tham số 14 Ngày (Luồng 1 + Luồng 2 Hybrid)...")
            from scripts import tuning_build_dataset, tuning_report
            from scripts.tuning_common import RECOMMENDATIONS_PATH, load_live_params, timeframe_minutes

            tuning_ohlcv_store = ParquetOHLCVStore(str(self.data_dir / "tuning" / "ohlcv"))
            # 1. Đồng bộ OHLCV từ Core Bridge (hoặc MT5/local) vào data/tuning/ohlcv
            core_status = self.check_core_connection()
            core_syms = (core_status.get("core") or {}).get("active_symbols") or {}

            for sym in LIVE_SYMBOLS:
                lp = core_syms.get(sym) or load_live_params(sym)
                tfs = {lp["trigger_tf"], lp["setup_tf"], lp["macro_tf"]}
                tf_req: dict[str, int] = {}
                for tf in tfs:
                    per_d = 1440.0 / max(timeframe_minutes(tf), 1)
                    tf_req[tf] = min(9500, int(per_d * 23) + 400)
                fetched = self._fetch_frames_for_symbol(sym, tf_req)
                for tf, df in fetched.items():
                    if not df.empty:
                        tuning_ohlcv_store.save_frame(tf, sym.upper(), df)

                self.log(f"  • Đang replay ứng viên L1 + L2 (v8 Major-Only) cho {sym}...")
                tuning_build_dataset.build_symbol(
                    sym, [2, 3], [0.06, 0.08, 0.10, 0.12, 0.14, 0.16], days=14, full=False
                )

            # 2. Chạy kiểm định 7 cổng thống kê cứng
            old_argv = list(sys.argv)
            try:
                sys.argv = ["tuning_report.py", "--days", "14"]
                tuning_report.main()
            finally:
                sys.argv = old_argv

            rec = json.loads(RECOMMENDATIONS_PATH.read_text(encoding="utf-8")) if RECOMMENDATIONS_PATH.exists() else {}
            to_apply = rec.get("apply") or []
            applied_items: list[str] = []

            if to_apply and self.config.get("auto_apply_tuning", True):
                cli_to_field = {
                    "displacement_mult": "displacement_mult",
                    "max_penetration_atr": "max_penetration_atr",
                    "min_wick_body_ratio": "min_wick_body_ratio",
                    "eqh_tolerance_atr": "eqh_tolerance_atr",
                    "swing_left": "swing_left",
                }
                for item in to_apply:
                    sym = item["symbol"]
                    param = item["param"]
                    new_val = item["to"]
                    field_name = cli_to_field.get(param)
                    if not field_name:
                        continue
                    try:
                        self.bridge_post("/api/bridge/smc-params", {"symbol": sym, field_name: new_val, "log_cooldown": True})
                        msg = f"{sym} [{item.get('flow','ALL')}] {param}: {item['live']} -> {new_val}"
                        applied_items.append(msg)
                        self.log(f"✅ Đã áp dụng tham số vượt 7 cổng sang Core: {msg}")
                    except Exception as exc:
                        self.log(f"⚠️ Không đẩy được {sym}.{param} qua Bridge ({exc}), thử lưu cục bộ...")
                        from scripts.update_smc_params import update_params
                        update_params(sym, **{field_name: new_val})
                        applied_items.append(f"{sym} {param}: {item['live']} -> {new_val} (local)")
            else:
                self.log("✓ Không có tham số nào cần thay đổi (giữ nguyên 100% cấu hình ổn định hiện tại).")

            # Ghi tóm tắt vào tuning_journal.md
            journal_md = self.reports_dir / "tuning_journal.md"
            journal_md.parent.mkdir(parents=True, exist_ok=True)
            entry_txt = (
                f"\n## {datetime.now(HCM):%Y-%m-%d %H:%M} (GMT+7) — RadarQuant Auto-Tuning (14d)\n"
                f"- Đã áp dụng: {', '.join(applied_items) if applied_items else 'Không đổi tham số nào (giữ nguyên cấu hình)'}\n"
            )
            with journal_md.open("a", encoding="utf-8") as fh:
                fh.write(entry_txt)

            self.last_runs["daily_tuning"] = datetime.now(HCM).strftime("%Y-%m-%d %H:%M:%S")
            return {"ok": True, "recommendations_count": len(to_apply), "applied": applied_items}
        except Exception as exc:
            self.log(f"❌ Lỗi chạy Pipeline Tinh chỉnh 14 ngày: {exc}")
            return {"ok": False, "message": str(exc)}
        finally:
            self.running_job = None

    # ------------------------------------------------------------------ JOB 3: MONTHLY 30D STRATEGY AUDIT
    def run_monthly_audit_job(self) -> dict[str, Any]:
        if self.running_job:
            return {"ok": False, "message": f"Đang bận chạy tác vụ: {self.running_job}"}
        self.running_job = "monthly_audit"
        try:
            self.log("📊 [Tầng 3] Bắt đầu Kiểm toán Sức khỏe Chiến lược 30 Ngày (Read-Only)...")
            from scripts import monthly_strategy_audit

            old_argv = list(sys.argv)
            try:
                sys.argv = ["monthly_strategy_audit.py", "--days", "30"]
                monthly_strategy_audit.main()
            finally:
                sys.argv = old_argv

            self.last_runs["monthly_audit"] = datetime.now(HCM).strftime("%Y-%m-%d %H:%M:%S")
            self.log("✅ Hoàn tất xuất báo cáo Kiểm toán 30 ngày tại reports/monthly_strategy_audit_latest.md!")
            return {"ok": True}
        except Exception as exc:
            self.log(f"❌ Lỗi chạy Kiểm toán Chiến lược 30 ngày: {exc}")
            return {"ok": False, "message": str(exc)}
        finally:
            self.running_job = None

    # ------------------------------------------------------------------ SCHEDULER LOOP
    def scheduler_loop(self) -> None:
        self.log("⏱️ Bộ lập lịch nền RadarQuant Studio đã kích hoạt (Múi giờ Asia/Ho_Chi_Minh).")
        while not self.stop_event.wait(20.0):
            now_vn = datetime.now(HCM)
            cfg = self.config
            date_key = now_vn.strftime("%Y-%m-%d")

            # 1. Session Liquidity Map (06:30, 13:30, 18:30 GMT+7)
            if cfg.get("enable_session_map", True):
                s_hours = cfg.get("session_hours_vn") or [6, 13, 18]
                s_min = int(cfg.get("session_minute_vn", 30))
                slot_id = f"map:{date_key}:{now_vn.hour:02d}:{s_min:02d}"
                if now_vn.hour in s_hours and now_vn.minute == s_min and slot_id not in self._fired_slots:
                    self._fired_slots.add(slot_id)
                    threading.Thread(target=self.run_session_liquidity_job, daemon=True).start()

            # 2. Daily Parameter Tuning (04:00 GMT+7)
            if cfg.get("enable_daily_tuning", True):
                t_hr = int(cfg.get("tuning_hour_vn", 4))
                t_mn = int(cfg.get("tuning_minute_vn", 0))
                slot_id = f"tune:{date_key}:{t_hr:02d}:{t_mn:02d}"
                if now_vn.hour == t_hr and now_vn.minute == t_mn and slot_id not in self._fired_slots:
                    self._fired_slots.add(slot_id)
                    threading.Thread(target=self.run_daily_tuning_job, daemon=True).start()

            # 3. Monthly Strategy Audit (Day 1, 09:00 GMT+7)
            if cfg.get("enable_monthly_audit", True):
                a_day = int(cfg.get("audit_day", 1))
                a_hr = int(cfg.get("audit_hour_vn", 9))
                slot_id = f"audit:{date_key}"
                if now_vn.day == a_day and now_vn.hour == a_hr and now_vn.minute == 0 and slot_id not in self._fired_slots:
                    self._fired_slots.add(slot_id)
                    threading.Thread(target=self.run_monthly_audit_job, daemon=True).start()


QUANT_DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="utf-8"/>
<title>RadarQuant Studio — Automation & Strategy R&D</title>
<style>
  :root { --bg:#0b1120; --card:#131c31; --border:#233252; --accent:#2bd9a7; --blue:#38bdf8; --warn:#fbbf24; --text:#e2e8f0; --muted:#94a3b8; }
  * { box-sizing:border-box; font-family:'Segoe UI',system-ui,sans-serif; }
  body { margin:0; background:var(--bg); color:var(--text); padding:20px 26px; }
  .top { display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid var(--border); padding-bottom:14px; margin-bottom:20px; }
  .brand { display:flex; align-items:center; gap:12px; }
  .badge { padding:5px 12px; border-radius:999px; font-size:12px; font-weight:600; background:#1e293b; border:1px solid var(--border); }
  .badge.ok { background:rgba(43,217,167,0.14); color:var(--accent); border-color:var(--accent); }
  .badge.err { background:rgba(248,113,113,0.14); color:#f87171; border-color:#f87171; }
  .grid { display:grid; grid-template-columns:1fr 1fr 1fr; gap:16px; margin-bottom:18px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:16px; }
  .card h3 { margin:0 0 8px 0; font-size:15px; color:#fff; display:flex; justify-content:space-between; align-items:center; }
  .muted { color:var(--muted); font-size:12.5px; line-height:1.5; }
  button { background:var(--accent); color:#062019; border:none; padding:8px 14px; border-radius:8px; font-weight:700; cursor:pointer; font-size:13px; }
  button.sec { background:#1e293b; color:var(--text); border:1px solid var(--border); }
  button:disabled { opacity:0.5; cursor:not-allowed; }
  input[type=text], input[type=password] { background:#0b1120; border:1px solid var(--border); color:#fff; padding:7px 10px; border-radius:7px; width:100%; }
  .row2 { display:grid; grid-template-columns:1.1fr 1.9fr; gap:16px; }
  pre { background:#080d1a; border:1px solid var(--border); border-radius:10px; padding:12px; font-family:Consolas,monospace; font-size:12px; max-height:360px; overflow:auto; white-space:pre-wrap; color:#cbd5e1; margin:0; }
  .tabs { display:flex; gap:8px; margin-bottom:10px; }
  label.chk { display:flex; align-items:center; gap:8px; font-size:13px; margin:8px 0; cursor:pointer; }
</style>
</head>
<body>
  <div class="top">
    <div class="brand">
      <div style="font-size:24px;">🧠</div>
      <div>
        <div style="font-size:19px;font-weight:800;">RadarQuant Studio <span style="color:var(--blue);font-size:13px;">v2.0 Standalone</span></div>
        <div class="muted">Bộ não Tự động hóa 3 Tầng (Khiên Tin Đỏ • Tinh chỉnh L1+L2 • Kiểm toán Chiến lược)</div>
      </div>
    </div>
    <div id="coreBadge" class="badge">Đang kiểm tra kết nối Core...</div>
  </div>

  <div class="grid">
    <div class="card">
      <h3><span>🛡️ Tầng 1: Bản đồ & Khiên Tin Đỏ</span> <span class="badge ok">06:30 • 13:30 • 18:30</span></h3>
      <div class="muted">Quét lịch kinh tế High-Impact (48–60h) + Trích xuất Điểm Tựa Tuần (🎯 Weekly S/R Anchor) & 90+ mốc D1/W1/M1/Session đẩy nóng sang Core đầu mỗi phiên Á - Âu - Mỹ.</div>
      <div class="muted" style="margin:8px 0;">Lần chạy gần nhất: <b id="lastMap">-</b></div>
      <button onclick="triggerJob('session_map')" id="btnMap">⚡ Cập nhật Bản đồ & Tin Đỏ Ngay</button>
    </div>

    <div class="card">
      <h3><span>🔬 Tầng 2: Tinh chỉnh L1 + L2 (14d)</span> <span class="badge ok">04:00 Hàng ngày</span></h3>
      <div class="muted">Replay 14 ngày không nhìn trước tương lai, kiểm định 7 cổng thống kê cứng độc lập cho cả Luồng 1 & Luồng 2 Hybrid.</div>
      <div class="muted" style="margin:8px 0;">Lần chạy gần nhất: <b id="lastTune">-</b></div>
      <button onclick="triggerJob('daily_tuning')" id="btnTune">⚡ Chạy Tinh chỉnh 14 Ngày Ngay</button>
    </div>

    <div class="card">
      <h3><span>📊 Tầng 3: Kiểm toán Chiến lược (30d)</span> <span class="badge ok">Ngày 01 • 09:00</span></h3>
      <div class="muted">100% Read-Only: Tổng hợp hiệu suất thực chiến 30 ngày theo mã, phiên, Partial TP & gắn cờ cảnh báo suy thoái cấu trúc.</div>
      <div class="muted" style="margin:8px 0;">Lần chạy gần nhất: <b id="lastAudit">-</b></div>
      <button onclick="triggerJob('monthly_audit')" id="btnAudit">⚡ Xuất Báo cáo Kiểm toán Ngay</button>
    </div>
  </div>

  <div class="row2">
    <div class="card">
      <h3>🔗 Liên kết với App 1 (RadarTrading Core)</h3>
      <div class="muted" style="margin-bottom:6px;">Địa chỉ RadarTrading Core (cùng máy để <code>http://127.0.0.1:8000</code> hoặc IP VPS):</div>
      <input type="text" id="coreUrl" placeholder="http://127.0.0.1:8000"/>
      <div class="muted" style="margin:8px 0 6px;">Khóa bảo mật <code>X-Bridge-Key</code> (để trống nếu chạy cùng máy):</div>
      <input type="password" id="bridgeKey" placeholder="Nhập BRIDGE_API_KEY nếu kết nối VPS từ xa"/>

      <div style="border-top:1px solid var(--border);margin:12px 0;padding-top:8px;">
        <label class="chk"><input type="checkbox" id="chkMap"/> Bật tự động cập nhật Bản đồ đầu 3 phiên (06:30, 13:30, 18:30)</label>
        <label class="chk"><input type="checkbox" id="chkTune"/> Bật tự động Tinh chỉnh tham số 04:00 sáng</label>
        <label class="chk"><input type="checkbox" id="chkApply"/> Tự động đẩy tham số vượt đủ 7 cổng sang Core</label>
        <label class="chk"><input type="checkbox" id="chkAudit"/> Bật tự động Kiểm toán chiến lược ngày 01 hàng tháng</label>
      </div>
      <button onclick="saveCfg()">💾 Lưu Cấu Hình Liên Kết & Lịch</button>
      <div id="coreDetail" class="muted" style="margin-top:12px;"></div>
    </div>

    <div class="card">
      <div class="tabs">
        <button class="sec" onclick="loadTab('logs')">📜 Nhật ký Hoạt động Live</button>
        <button class="sec" onclick="loadTab('audit')">📊 Báo cáo Kiểm toán 30d</button>
        <button class="sec" onclick="loadTab('tuning')">🔬 Báo cáo Tinh chỉnh 14d</button>
        <button class="sec" onclick="loadTab('map')">🗺️ JSON Bản đồ Thanh khoản</button>
      </div>
      <pre id="viewer">Đang tải dữ liệu...</pre>
    </div>
  </div>

<script>
let currentTab = 'logs';
async function refreshState() {
  const r = await fetch('/api/quant/state');
  const d = await r.json();
  document.getElementById('lastMap').textContent = d.last_runs.session_map;
  document.getElementById('lastTune').textContent = d.last_runs.daily_tuning;
  document.getElementById('lastAudit').textContent = d.last_runs.monthly_audit;

  const b = document.getElementById('coreBadge');
  if (d.core_link.connected) {
    const c = d.core_link.core;
    b.className = 'badge ok';
    b.textContent = `🟢 Đã liên kết Core (${c.trading_mode.toUpperCase()}) • ${c.liquidity_map.total_key_levels} mốc cản • ${c.open_positions_count}/5 lệnh`;
    const detailEl = document.getElementById('coreDetail');
    detailEl.textContent = '';
    const bTag = document.createElement('b');
    bTag.textContent = 'Tóm tắt Vĩ mô trên Core: ';
    detailEl.appendChild(bTag);
    detailEl.appendChild(document.createTextNode(c.liquidity_map.macro_summary || 'Chưa có'));
  } else {
    b.className = 'badge err';
    b.textContent = '🔴 Core đang tắt (Quant vẫn chạy độc lập)';
    document.getElementById('coreDetail').textContent = 'Chi tiết: ' + (d.core_link.error || '');
  }

  const busy = !!d.running_job;
  ['btnMap','btnTune','btnAudit'].forEach(id => document.getElementById(id).disabled = busy);
  if (currentTab === 'logs') {
    document.getElementById('viewer').textContent = (d.logs || []).join('\\n') || 'Chưa có log.';
  }
}

async function initForm() {
  const r = await fetch('/api/quant/state');
  const d = await r.json();
  const c = d.config;
  document.getElementById('coreUrl').value = c.core_url || 'http://127.0.0.1:8000';
  document.getElementById('bridgeKey').value = c.bridge_api_key || '';
  document.getElementById('chkMap').checked = !!c.enable_session_map;
  document.getElementById('chkTune').checked = !!c.enable_daily_tuning;
  document.getElementById('chkApply').checked = !!c.auto_apply_tuning;
  document.getElementById('chkAudit').checked = !!c.enable_monthly_audit;
  refreshState();
}

async function saveCfg() {
  const body = {
    core_url: document.getElementById('coreUrl').value.trim(),
    bridge_api_key: document.getElementById('bridgeKey').value.trim(),
    enable_session_map: document.getElementById('chkMap').checked,
    enable_daily_tuning: document.getElementById('chkTune').checked,
    auto_apply_tuning: document.getElementById('chkApply').checked,
    enable_monthly_audit: document.getElementById('chkAudit').checked,
  };
  await fetch('/api/quant/config', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)});
  refreshState();
}

async function triggerJob(job) {
  currentTab = 'logs';
  await fetch('/api/quant/run/' + job, {method:'POST'});
  setTimeout(refreshState, 400);
}

async function loadTab(tab) {
  currentTab = tab;
  if (tab === 'logs') { refreshState(); return; }
  const r = await fetch('/api/quant/report/' + tab);
  const d = await r.json();
  document.getElementById('viewer').textContent = d.content || 'Chưa có báo cáo.';
}

initForm();
setInterval(refreshState, 3000);
</script>
</body>
</html>
"""


class QuantConfigUpdate(BaseModel):
    core_url: str = "http://127.0.0.1:8000"
    bridge_api_key: str = ""
    enable_session_map: bool = True
    enable_daily_tuning: bool = True
    auto_apply_tuning: bool = True
    enable_monthly_audit: bool = True


def build_quant_fastapi(state: QuantEngineState) -> FastAPI:
    qapp = FastAPI(title="RadarQuant Studio", version="2.0.0")

    @qapp.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        return HTMLResponse(QUANT_DASHBOARD_HTML)

    @qapp.get("/api/quant/state")
    async def api_state() -> dict[str, Any]:
        return {
            "config": state.config,
            "running_job": state.running_job,
            "last_runs": state.last_runs,
            "logs": state.logs[-120:],
            "core_link": state.check_core_connection(),
        }

    @qapp.post("/api/quant/config")
    async def api_save_config(req: QuantConfigUpdate) -> dict[str, Any]:
        state.save_config(req.model_dump())
        return {"ok": True}

    @qapp.post("/api/quant/run/{job_name}")
    async def api_run_job(job_name: str) -> dict[str, Any]:
        if job_name == "session_map":
            threading.Thread(target=state.run_session_liquidity_job, daemon=True).start()
        elif job_name == "daily_tuning":
            threading.Thread(target=state.run_daily_tuning_job, daemon=True).start()
        elif job_name == "monthly_audit":
            threading.Thread(target=state.run_monthly_audit_job, daemon=True).start()
        else:
            return {"ok": False, "message": "Unknown job"}
        return {"ok": True, "started": job_name}

    @qapp.get("/api/quant/report/{kind}")
    async def api_read_report(kind: str) -> dict[str, Any]:
        mapping = {
            "audit": state.reports_dir / "monthly_strategy_audit_latest.md",
            "tuning": state.reports_dir / "tuning_report_latest.md",
            "map": state.data_dir / "daily_liquidity_map.json",
        }
        p = mapping.get(kind)
        if p and p.exists():
            return {"ok": True, "content": p.read_text(encoding="utf-8", errors="ignore")[:45000]}
        return {"ok": False, "content": f"Chưa có file {p.name if p else kind}. Hãy bấm 'Chạy Ngay' để khởi tạo."}

    return qapp


def run_quant_studio(port: int | None = None, headless: bool = False) -> int:
    os.chdir(APP_ROOT)
    target_port = port or 8090
    if not headless and is_port_open("127.0.0.1", target_port):
        open_native_app_window(
            f"http://127.0.0.1:{target_port}",
            title="RadarQuant Studio — Automation & R&D",
            profile_tag="quant",
        )
        return 0
    state = QuantEngineState(APP_ROOT)
    chosen_port = port or find_free_port(target_port)
    url = f"http://127.0.0.1:{chosen_port}"

    sched_thread = threading.Thread(target=state.scheduler_loop, daemon=True, name="quant-scheduler")
    sched_thread.start()

    qapp = build_quant_fastapi(state)
    uv_cfg = uvicorn.Config(qapp, host="127.0.0.1", port=chosen_port, log_level="warning", log_config=None)
    server = uvicorn.Server(uv_cfg)
    srv_thread = threading.Thread(target=server.run, daemon=True, name="quant-web")
    srv_thread.start()

    state.log(f"🌐 Giao diện RadarQuant Studio sẵn sàng tại {url}")

    if headless:
        try:
            while not state.stop_event.is_set():
                time.sleep(1.0)
        except KeyboardInterrupt:
            state.stop_event.set()
        return 0

    import tkinter as tk
    from tkinter import messagebox

    hub = tk.Tk()
    hub.title("🧠 RadarQuant Studio — Trung Tâm Automation & R&D")
    hub.configure(bg="#0b1120")
    hub.resizable(False, False)
    center_and_front_tk(hub, 540, 350)

    tray_ref: list = []

    wrap = tk.Frame(hub, bg="#0b1120", padx=24, pady=20)
    wrap.pack(fill="both", expand=True)

    tk.Label(
        wrap,
        text="🧠 RADARQUANT STUDIO (AUTOMATION 3 TẦNG)",
        bg="#0b1120",
        fg="#38bdf8",
        font=("Segoe UI", 12, "bold"),
    ).pack(anchor="w")
    tk.Label(
        wrap,
        text=f"Cổng Studio: {url}  •  Core mục tiêu: {state.config.get('core_url')}",
        bg="#0b1120",
        fg="#94a3b8",
        font=("Consolas", 8),
    ).pack(anchor="w", pady=(2, 12))

    status_box = tk.Frame(wrap, bg="#131c31", padx=14, pady=12)
    status_box.pack(fill="x", pady=(0, 14))
    status_lbl = tk.Label(
        status_box,
        text="⏳ Đang mở cổng điều khiển RadarQuant Studio...",
        bg="#131c31",
        fg="#fbbf24",
        font=("Segoe UI", 9, "bold"),
    )
    status_lbl.pack(anchor="w")

    def _open_ui() -> None:
        open_native_app_window(url, profile_tag="RadarQuantStudio")

    def _run_map_now() -> None:
        status_lbl.config(text="⚡ Đang quét Lịch Tin Đỏ & tính lại Bản đồ 5 mã...", fg="#fbbf24")
        def _bg() -> None:
            res = state.run_session_liquidity_job()
            msg = (
                f"✅ Đã cập nhật {res.get('total_levels', 0)} mốc Key Levels!"
                if res.get("ok")
                else f"⚠️ {res.get('message')}"
            )
            hub.after(0, lambda: status_lbl.config(text=msg, fg="#2bd9a7" if res.get("ok") else "#f87171"))
        threading.Thread(target=_bg, daemon=True).start()

    def _hide_to_tray() -> None:
        if tray_ref:
            hub.withdraw()
        else:
            hub.iconify()

    def _full_quit() -> None:
        if messagebox.askyesno("Thoát RadarQuant Studio", "Bạn có muốn dừng lịch trình Automation và thoát RadarQuant Studio?", parent=hub):
            state.stop_event.set()
            server.should_exit = True
            if tray_ref:
                try:
                    tray_ref[0].stop()
                except Exception:
                    pass
            hub.destroy()

    hub.protocol("WM_DELETE_WINDOW", _hide_to_tray)

    tk.Button(
        wrap,
        text="🖥️ Mở Màn Hình Điều Khiển RadarQuant Studio (App Window)",
        command=_open_ui,
        bg="#38bdf8",
        fg="#061826",
        font=("Segoe UI", 10, "bold"),
        relief="flat",
        pady=9,
    ).pack(fill="x", pady=(0, 8))

    row2 = tk.Frame(wrap, bg="#0b1120")
    row2.pack(fill="x", pady=(0, 10))
    tk.Button(
        row2,
        text="⚡ Cập Nhật Bản Đồ & Tin Đỏ Ngay",
        command=_run_map_now,
        bg="#1e293b",
        fg="#2bd9a7",
        font=("Segoe UI", 9, "bold"),
        relief="flat",
        pady=6,
    ).pack(side="left", fill="x", expand=True, padx=(0, 5))
    def _open_browser_default() -> None:
        try:
            if hasattr(os, "startfile"):
                os.startfile(url)  # type: ignore[attr-defined]
                return
        except Exception:
            pass
        import webbrowser
        webbrowser.open(url)

    tk.Button(
        row2,
        text="🌐 Mở bằng Trình duyệt mặc định",
        command=_open_browser_default,
        bg="#1e293b",
        fg="#e2e8f0",
        font=("Segoe UI", 9),
        relief="flat",
        pady=6,
    ).pack(side="left", fill="x", expand=True, padx=(5, 0))

    row3 = tk.Frame(wrap, bg="#0b1120")
    row3.pack(fill="x", side="bottom")
    tk.Button(
        row3,
        text="🔽 Thu xuống Khay hệ thống (Chạy ngầm)",
        command=_hide_to_tray,
        bg="#0f172a",
        fg="#94a3b8",
        font=("Segoe UI", 9),
        relief="flat",
        padx=10,
        pady=5,
    ).pack(side="left")
    tk.Button(
        row3,
        text="❌ Thoát Studio",
        command=_full_quit,
        bg="#3f1d2e",
        fg="#fca5a5",
        font=("Segoe UI", 9, "bold"),
        relief="flat",
        padx=12,
        pady=5,
    ).pack(side="right")

    def _start_tray() -> None:
        try:
            import pystray

            img = create_tray_icon_image(accent_rgb=(56, 189, 248))
            if img is None:
                return
            menu = pystray.Menu(
                pystray.MenuItem("🧠 Hiện Bảng Điều Khiển Studio", lambda icon, item: hub.after(0, lambda: center_and_front_tk(hub, 540, 350)), default=True),
                pystray.MenuItem("🖥️ Mở Giao Diện RadarQuant Studio", lambda icon, item: hub.after(0, _open_ui)),
                pystray.MenuItem("⚡ Cập nhật Bản đồ & Tin Đỏ Ngay", lambda icon, item: hub.after(0, _run_map_now)),
                pystray.Menu.SEPARATOR,
                pystray.MenuItem("❌ Thoát RadarQuant Studio", lambda icon, item: hub.after(0, _full_quit)),
            )
            tray = pystray.Icon("RadarQuantStudio", img, "RadarQuant Studio (Automation 24/7)", menu)
            tray_ref.append(tray)
            tray.run()
        except Exception:
            pass

    threading.Thread(target=_start_tray, daemon=True, name="radar-quant-tray").start()

    def _poll_ready(attempt: int = 0) -> None:
        if is_port_open("127.0.0.1", chosen_port):
            status_lbl.config(text=f"🟢 Đang hoạt động tại {url} (Lịch trình 3 tầng sẵn sàng)", fg="#2bd9a7")
            _open_ui()
            return
        if attempt < 40:
            hub.after(250, lambda: _poll_ready(attempt + 1))
        else:
            status_lbl.config(text=f"⚠️ Cổng {chosen_port} khởi động chậm — bấm 'Mở Giao Diện' để thử lại", fg="#fbbf24")

    hub.after(200, _poll_ready)
    hub.mainloop()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="RadarQuant Studio — Standalone Windows Automation App")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--headless", action="store_true")
    args = parser.parse_args()
    return run_quant_studio(port=args.port, headless=args.headless)


if __name__ == "__main__":
    raise SystemExit(main())
