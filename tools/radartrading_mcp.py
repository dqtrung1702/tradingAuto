from __future__ import annotations

import argparse
import contextlib
from datetime import datetime, timedelta, timezone
import io
import json
import math
import os
from pathlib import Path
import subprocess
import sys
from typing import Any
from zoneinfo import ZoneInfo

WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
if str(WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT))

from tools import agent_bus
from tools.parity_drift_audit import run_parity_drift_audit
from tools.radartrading_ops import (
    apply_verified_flow_update,
    audit_boss_operations,
    build_pit_boss_payload,
    check_open_positions_for_flow,
    compare_manifests_programmatic,
    evaluate_graduation_gates,
    get_flows_roster_ssot,
    inspect_trade_xray,
    resolve_root_dir,
    run_boss_replay_harness,
)

SERVER_NAME = "radartrading-ops-mcp"
SERVER_VERSION = "1.0.0"
SUPPORTED_PROTOCOL_VERSIONS: tuple[str, ...] = ("2024-11-05", "2025-03-26")
DEFAULT_PROTOCOL_VERSION = "2025-03-26"

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "radartrading_get_roster_ssot",
        "description": (
            "Đọc trạng thái hợp nhất SSOT 3 tầng (Code Default -> JSON Seed -> SQLite Override), "
            "effective_config hash/degraded, kiểm tra xung đột DB, vị thế đang mở, hiệu suất trong ngày "
            "và chỉ số trượt SL 30 ngày (Rolling SL Drift) của toàn bộ các luồng RadarTrading."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "flow_id": {
                    "type": "string",
                    "description": "Mã định danh luồng cần tra cứu (ví dụ: B1, X1, X2). Bỏ trống để lấy toàn bộ 34 luồng.",
                },
                "only_open": {
                    "type": "boolean",
                    "description": "Nếu true, chỉ trả về các luồng đang có vị thế OPEN.",
                },
                "only_creeping_sl": {
                    "type": "boolean",
                    "description": "Nếu true, chỉ trả về các luồng đang phát cảnh báo trượt SL cuối kỳ (CREEPING_SL_ALERT hoặc WATCH).",
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_check_open_positions",
        "description": (
            "Kiểm tra toàn bộ vị thế đang mở của một luồng trên cả kho SQLite Live/chung "
            "lẫn kho SQLite Paper cô lập trước khi thay đổi cấu hình."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "flow_id": {
                    "type": "string",
                    "description": "Mã định danh luồng trong 34 luồng (ví dụ: B1, X2, E1).",
                },
            },
            "required": ["flow_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_evaluate_graduation_gates",
        "description": (
            "Chấm điểm cổng tốt nghiệp PAPER <-> LIVE cho toàn bộ 34 luồng từ manifest backtest "
            "(kiểm định số lệnh, Profit Factor, Net R, MaxDD, Walk-Forward H1/H2 và Tick-Exact)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "manifest_path": {
                    "type": "string",
                    "description": "Đường dẫn tới file manifest JSON của scripts/backtest_live_parity.py.",
                },
                "min_trades": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Số lệnh đóng tối thiểu để xét chuẩn LIVE (mặc định 15).",
                },
                "min_pf": {
                    "type": "number",
                    "minimum": 0,
                    "description": "Profit Factor tối thiểu để xét chuẩn LIVE (mặc định 1.30).",
                },
                "max_dd_r": {
                    "type": "number",
                    "minimum": 0,
                    "description": "Trần Max Drawdown tính theo R cho phép ở LIVE (mặc định 6.5).",
                },
            },
            "required": ["manifest_path"],
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_inspect_trade_xray",
        "description": (
            "Chụp X-Quang nhân quả (0 look-ahead) các cây nến đa khung, thiên kiến cấu trúc, "
            "khoảng cách EMA21, Order Block ngược chiều, bệnh lý MFE/MAE và chẩn đoán Tư duy Ngược "
            "anti_hunt_forensics (5 lỗ hổng phơi nhiễm SL/Entry trước nhà cái) quanh lệnh giao dịch."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "manifest_path": {
                    "type": "string",
                    "description": "Đường dẫn tới file manifest JSON của backtest.",
                },
                "flow_id": {
                    "type": "string",
                    "description": "Lọc theo mã luồng cụ thể (ví dụ: X2). Bỏ trống để quét mọi luồng.",
                },
                "outcome_filter": {
                    "type": "string",
                    "description": "Lọc theo kết quả lệnh (mặc định 'SL'; dùng 'ALL' để lấy mọi lệnh đóng).",
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Số lượng lệnh gần nhất cần chụp X-Quang (mặc định 5).",
                },
            },
            "required": ["manifest_path"],
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_apply_verified_update",
        "description": (
            "Áp dụng cập nhật cấu hình đồng bộ 3 tầng (SQLite + JSON Seed + Hot-Reload) cho một luồng "
            "với chốt khóa vị thế đang mở (Open-Position Lock), khóa PARITY_LOCKED và cổng chống overfit A/B 5 tiêu chí "
            "(Net R, MaxDD, Rejected Expectancy < 0, Walk-Forward H1/H2, no_new_tail_sl_creep + khớp start_utc)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "flow_id": {
                    "type": "string",
                    "description": "Mã định danh luồng cần cập nhật (ví dụ: X2, B1).",
                },
                "updates": {
                    "type": "object",
                    "description": "Từ điển tham số cần cập nhật cho luồng.",
                    "additionalProperties": True,
                },
                "baseline_manifest": {
                    "type": "string",
                    "description": "Đường dẫn manifest Baseline phục vụ kiểm định A/B bắt buộc khi đổi tham số chiến lược/rủi ro.",
                },
                "candidate_manifest": {
                    "type": "string",
                    "description": "Đường dẫn manifest Candidate phục vụ kiểm định A/B bắt buộc khi đổi tham số chiến lược/rủi ro.",
                },
                "require_ab_pass": {
                    "type": "boolean",
                    "description": "Bắt buộc vượt qua đủ 5 cổng kiểm định A/B chống overfit (mặc định true).",
                },
                "hot_reload": {
                    "type": "boolean",
                    "description": "Tự động đồng bộ hot-reload vào FastAPI server đang chạy trên localhost sau khi lưu SQLite/JSON (mặc định true).",
                },
                "api_url": {
                    "type": "string",
                    "description": "URL máy chủ FastAPI nội bộ tùy chọn cho hot-reload (mặc định http://127.0.0.1:8000).",
                },
                "override_parity_lock_reason": {
                    "type": "string",
                    "description": "Lý do kiểm toán bắt buộc khi cần vượt khóa PARITY_LOCKED khẩn cấp (ghi sự kiện PARITY_LOCK_OVERRIDE vào Agent Bus).",
                },
            },
            "required": ["flow_id", "updates"],
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_run_parity_drift_audit",
        "description": (
            "Đối chiếu sai lệch khớp lệnh thực tế Live/Paper trên 35 file SQLite với manifest "
            "Backtest True Live-Parity (5 nhóm: MATCHED_CLEAN, EXECUTION_COST_DRIFT, LIFECYCLE_DRIFT, "
            "BT_ONLY_DATA_OR_GATE, LOGIC_PARITY_ALERT)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "manifest_path": {
                    "type": "string",
                    "description": "Đường dẫn tới file manifest JSON của scripts/backtest_live_parity.py.",
                },
                "flows": {
                    "type": "string",
                    "description": "Danh sách mã luồng phân tách bằng dấu phẩy (ví dụ: 'X2,B1'). Bỏ trống để kiểm toán mọi luồng.",
                },
                "data_dir": {
                    "type": "string",
                    "description": "Đường dẫn thư mục chứa các file SQLite cần đối chiếu (mặc định <root_dir>/data).",
                },
                "write_reports": {
                    "type": "boolean",
                    "description": "Nếu true, xuất báo cáo JSON và Markdown ra đĩa (mặc định false).",
                },
                "out_json": {
                    "type": "string",
                    "description": "Đường dẫn xuất báo cáo JSON tùy chọn.",
                },
                "out_md": {
                    "type": "string",
                    "description": "Đường dẫn xuất báo cáo Markdown tùy chọn.",
                },
            },
            "required": ["manifest_path"],
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_compare_manifests",
        "description": (
            "Đối chứng A/B giữa manifest Baseline và Candidate theo cổng chống overfit "
            "(Net R, MaxDD, Rejected Expectancy < 0, Walk-Forward H1/H2 và SL Drift)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "baseline_manifest": {
                    "type": "string",
                    "description": "Đường dẫn tới file manifest Baseline JSON.",
                },
                "candidate_manifest": {
                    "type": "string",
                    "description": "Đường dẫn tới file manifest Candidate JSON.",
                },
                "flows": {
                    "type": "string",
                    "description": "Danh sách mã luồng phân tách bằng dấu phẩy (ví dụ: 'X2,B1'). Bỏ trống để đối chứng toàn bộ.",
                },
            },
            "required": ["baseline_manifest", "candidate_manifest"],
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_run_backtest",
        "description": (
            "Chạy Backtest True Live-Parity (scripts/backtest_live_parity.py) và trả về đường dẫn "
            "manifest JSON bất biến cùng tóm tắt hiệu suất phục vụ kiểm toán và tối ưu hóa."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "flows": {
                    "type": "string",
                    "description": "Danh sách mã luồng phân tách bằng dấu phẩy (ví dụ: 'X2,X3').",
                },
                "symbols": {
                    "type": "string",
                    "description": "Danh sách mã giao dịch phân tách bằng dấu phẩy (ví dụ: 'XAUUSDc,BTCUSDc').",
                },
                "days": {
                    "type": "number",
                    "exclusiveMinimum": 0,
                    "description": "Số ngày lịch sử lùi lại từ hiện tại (mặc định của script là 4.0).",
                },
                "since_vn": {
                    "type": "string",
                    "description": "Mốc bắt đầu giờ VN (ví dụ: '2026-12-01 00:00').",
                },
                "until_vn": {
                    "type": "string",
                    "description": "Mốc kết thúc giờ VN tùy chọn (ví dụ: '2026-12-10 00:00').",
                },
                "full": {
                    "type": "boolean",
                    "description": "Nếu true, chạy toàn bộ lịch sử OHLCV + Tick dài nhất sẵn có trong kho.",
                },
                "compare_db": {
                    "type": "boolean",
                    "description": "Nếu true, bật đối chiếu nhanh với lệnh trong SQLite DB (--compare-db).",
                },
                "seed_carry_from_db": {
                    "type": "boolean",
                    "description": "Nếu true, nạp mốc bận vị thế OPEN-CARRY từ DB (--seed-carry-from-db).",
                },
                "manifest_dir": {
                    "type": "string",
                    "description": "Thư mục lưu file manifest run_*.json tùy chọn.",
                },
                "timeout_sec": {
                    "type": "integer",
                    "minimum": 10,
                    "description": "Thời gian chờ tối đa tính bằng giây (mặc định 300).",
                },
                "reuse_cached_manifest": {
                    "type": "boolean",
                    "description": "Nếu true, tái sử dụng manifest sẵn có trong Agent Bus nếu trùng config_hash, luồng và còn mới.",
                },
                "max_cache_age_hours": {
                    "type": "number",
                    "exclusiveMinimum": 0,
                    "description": "Độ tuổi tối đa (giờ) của manifest cache khi reuse_cached_manifest=true (mặc định 12).",
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_bus_digest",
        "description": (
            "Đọc bản tóm tắt L0 của Agent Bus (≤ vài KB): sức khỏe 7d, parity, luồng cần chú ý kèm cờ, khóa parity, "
            "task đang mở. Fail-closed nếu nguồn gốc đã đổi so với lúc build."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "allow_stale": {"type": "boolean", "description": "Cho phép đọc digest lỗi thời (mặc định false)."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_bus_flow_cards",
        "description": "Đọc Flow Card L1 (hồ sơ hợp nhất tuning/parity/promotion/journal/drift/lock/task) cho các luồng chỉ định.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "flows": {"type": "string", "description": "Danh sách mã luồng phân tách bằng dấu phẩy (ví dụ: 'X5,B7')."},
                "allow_stale": {"type": "boolean", "description": "Cho phép đọc card lỗi thời (mặc định false)."},
            },
            "required": ["flows"],
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_bus_detail",
        "description": "Đọc lát cắt L2 của nguồn gốc cho đúng 1 luồng (tuning, parity, promotion, journal, drift, report, boss, ledger, manifests).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "flow": {"type": "string", "description": "Mã luồng (ví dụ: X5, hoặc ALL cho boss/ledger/manifests)."},
                "section": {"type": "string", "enum": list(agent_bus.DETAIL_SECTIONS), "description": "Lát cắt cần đọc."},
            },
            "required": ["flow", "section"],
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_bus_tasks",
        "description": "Liệt kê task R&D do Agent Bus định tuyến (parity_investigation, autopsy, rollback_test, config_change...).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "status": {"type": "string", "description": "OPEN (mặc định), CLAIMED, DONE, EXPIRED, DISMISSED hoặc ALL."},
                "flow": {"type": "string", "description": "Lọc theo mã luồng."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_boss_audit",
        "description": (
            "Kiểm toán chuyên sâu vận hành Luồng Boss AI: cấu hình hiện hành, hiệu suất boss_paper.db, "
            "phân rã điểm nghẽn từng nhóm điểm A-E, tỷ lệ watch_plan và đối chứng Veto (Saved SL vs Missed Win)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "days": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Số ngày lịch sử cần kiểm toán (mặc định 30).",
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_boss_pit_payload",
        "description": (
            "Dựng và chẩn đoán độ đầy đủ ngữ cảnh Boss AI chuẩn Point-in-Time (0 look-ahead: POI OB/FVG, "
            "Dealing Range, khung Micro, Session Killzone, Intermarket SMT, Positioning) tại thời điểm as_of "
            "cho một luồng hoặc mã giao dịch, kèm tùy chọn gọi thử agy CLI."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "flow_id": {"type": "string", "description": "Mã luồng trong roster SSOT (ví dụ: X5, B7, E3)."},
                "symbol": {"type": "string", "description": "Mã giao dịch tùy chọn nếu không truyền flow_id."},
                "as_of": {"type": "string", "description": "Mốc thời gian ISO 8601 UTC (bỏ trống để lấy thời điểm hiện tại)."},
                "enable_external_positioning": {"type": "boolean", "description": "Cho phép truy vấn OI/Funding Binance PIT (mặc định false)."},
                "include_candles": {"type": "boolean", "description": "Giữ nguyên mảng nến trong kết quả trả về (mặc định false để gọn nhẹ)."},
                "invoke_agy": {"type": "boolean", "description": "Chạy trực tiếp prompt AI_Signal_Review.md qua agy CLI (mặc định false)."},
                "model": {"type": "string", "description": "Tên model agy tùy chọn khi invoke_agy=true."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "radartrading_boss_replay",
        "description": (
            "Chạy Boss Replay Harness trên lịch sử boss_reviews.jsonl hoặc manifest backtest để đo độ phủ ngữ cảnh "
            "(POI, Micro TF, SMT) và tùy chọn chấm A/B qua agy CLI kèm mô phỏng kết quả MFE/MAE sau mốc as_of."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string", "enum": ["boss_reviews", "manifest"], "description": "Nguồn sự kiện replay (mặc định boss_reviews)."},
                "manifest_path": {"type": "string", "description": "Đường dẫn manifest JSON khi source='manifest'."},
                "flows": {"type": "string", "description": "Danh sách mã luồng phân tách bằng dấu phẩy (ví dụ: 'X5,B7')."},
                "days": {"type": "integer", "minimum": 1, "description": "Cửa sổ ngày khi đọc boss_reviews (mặc định 30)."},
                "limit": {"type": "integer", "minimum": 1, "description": "Số lượng sự kiện gần nhất cần replay (mặc định 15)."},
                "horizon_hours": {"type": "number", "exclusiveMinimum": 0, "description": "Cửa sổ giờ mô phỏng đường giá sau as_of (mặc định 12)."},
                "enable_external_positioning": {"type": "boolean", "description": "Truy vấn thêm positioning ngoại sinh PIT (mặc định false)."},
                "invoke_agy": {"type": "boolean", "description": "Gọi agy CLI chấm lại từng sự kiện (mặc định false)."},
                "model": {"type": "string", "description": "Tên model agy tùy chọn khi invoke_agy=true."},
            },
            "additionalProperties": False,
        },
    },
]

KNOWN_TOOL_NAMES: frozenset[str] = frozenset(t["name"] for t in TOOL_DEFINITIONS)


def _resolve_path_arg(raw_path: Any, base_root: Path, field_name: str) -> Path:
    txt = str(raw_path or "").strip()
    if not txt:
        raise ValueError(f"Missing required path parameter: {field_name}")
    p = Path(txt)
    if p.is_absolute():
        return p.resolve()
    in_root = (base_root / p).resolve()
    if in_root.exists():
        return in_root
    in_cwd = p.resolve()
    if in_cwd.exists():
        return in_cwd
    return in_root


def _coerce_bool(val: Any, field_name: str) -> bool:
    if isinstance(val, bool):
        return val
    raise ValueError(f"Parameter '{field_name}' must be a boolean.")


def _coerce_int(val: Any, field_name: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"Parameter '{field_name}' must be an integer.")
    return int(val)


def _coerce_float(val: Any, field_name: str) -> float:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"Parameter '{field_name}' must be a number.")
    out = float(val)
    if not math.isfinite(out):
        raise ValueError(f"Parameter '{field_name}' must be a finite number.")
    return out


def _reject_unknown_keys(arguments: dict[str, Any], allowed: set[str], tool_name: str) -> None:
    extra = sorted(set(arguments.keys()) - allowed)
    if extra:
        raise ValueError(f"Unsupported argument(s) for {tool_name}: {', '.join(extra)}")


def execute_mcp_tool(
    tool_name: str,
    arguments: dict[str, Any] | None = None,
    *,
    root_dir: Path | None = None,
) -> dict[str, Any]:
    name = str(tool_name or "").strip()
    if name not in KNOWN_TOOL_NAMES:
        raise ValueError(f"Unknown tool: {name!r}")
    if arguments is None:
        args: dict[str, Any] = {}
    elif isinstance(arguments, dict):
        args = dict(arguments)
    else:
        raise ValueError("Tool arguments must be a JSON object.")

    base_root = resolve_root_dir(root_dir)

    if name == "radartrading_get_roster_ssot":
        _reject_unknown_keys(args, {"flow_id", "only_open", "only_creeping_sl"}, name)
        roster = get_flows_roster_ssot(root_dir=base_root)
        raw_fid = args.get("flow_id")
        only_open = _coerce_bool(args["only_open"], "only_open") if ("only_open" in args and args["only_open"] is not None) else False
        only_creep = (
            _coerce_bool(args["only_creeping_sl"], "only_creeping_sl")
            if ("only_creeping_sl" in args and args["only_creeping_sl"] is not None)
            else False
        )

        flows_map: dict[str, dict[str, Any]] = dict(roster["flows"])
        if raw_fid is not None and str(raw_fid).strip():
            fid = str(raw_fid).strip().upper()
            if fid not in flows_map:
                raise ValueError(f"Unknown flow_id: {fid!r}")
            flows_map = {fid: flows_map[fid]}

        if only_open:
            flows_map = {
                k: v for k, v in flows_map.items() if len(v.get("open_positions") or []) > 0
            }

        if only_creep:
            flows_map = {
                k: v
                for k, v in flows_map.items()
                if bool((v.get("sl_drift_30d") or {}).get("alert"))
                or (v.get("sl_drift_30d") or {}).get("drift_status") == "WATCH"
            }

        if (
            len(flows_map) == len(roster["flows"])
            and not only_open
            and not only_creep
            and not (raw_fid and str(raw_fid).strip())
        ):
            return roster

        unique_open: set[tuple[str, str]] = set()
        live_cnt = 0
        paper_cnt = 0
        creep_list: list[str] = []
        watch_list: list[str] = []
        for f_key, entry in flows_map.items():
            if entry.get("requested_mode") == "LIVE":
                live_cnt += 1
            else:
                paper_cnt += 1
            for pos in entry.get("open_positions") or []:
                unique_open.add((str(pos["db_file"]), str(pos["position_id"])))
            if entry.get("enabled", True):
                d_info = entry.get("sl_drift_30d") or {}
                if bool(d_info.get("alert")):
                    creep_list.append(f_key)
                elif d_info.get("drift_status") == "WATCH":
                    watch_list.append(f_key)

        return {
            "generated_at_utc": roster["generated_at_utc"],
            "live_count": live_cnt,
            "paper_count": paper_cnt,
            "total_open_positions": len(unique_open),
            "creeping_sl_flows": creep_list,
            "watch_sl_flows": watch_list,
            "effective_config": roster.get("effective_config"),
            "storage_collisions": roster.get("storage_collisions"),
            "flows": flows_map,
        }

    if name == "radartrading_check_open_positions":
        _reject_unknown_keys(args, {"flow_id"}, name)
        raw_fid = args.get("flow_id")
        if raw_fid is None or not str(raw_fid).strip():
            raise ValueError("Missing required parameter: 'flow_id'.")
        fid = str(raw_fid).strip().upper()
        positions = check_open_positions_for_flow(fid, root_dir=base_root)
        return {
            "flow_id": fid,
            "has_open_positions": len(positions) > 0,
            "open_count": len(positions),
            "positions": positions,
        }

    if name == "radartrading_evaluate_graduation_gates":
        _reject_unknown_keys(args, {"manifest_path", "min_trades", "min_pf", "max_dd_r"}, name)
        mp = _resolve_path_arg(args.get("manifest_path"), base_root, "manifest_path")
        min_trades = _coerce_int(args["min_trades"], "min_trades") if ("min_trades" in args and args["min_trades"] is not None) else 15
        min_pf = _coerce_float(args["min_pf"], "min_pf") if ("min_pf" in args and args["min_pf"] is not None) else 1.30
        max_dd_r = _coerce_float(args["max_dd_r"], "max_dd_r") if ("max_dd_r" in args and args["max_dd_r"] is not None) else 6.5
        if min_trades < 1:
            raise ValueError("min_trades must be >= 1.")
        if min_pf < 0.0:
            raise ValueError("min_pf must be >= 0.")
        if max_dd_r < 0.0:
            raise ValueError("max_dd_r must be >= 0.")
        return evaluate_graduation_gates(
            mp,
            root_dir=base_root,
            min_trades=min_trades,
            min_pf=min_pf,
            max_dd_r=max_dd_r,
        )

    if name == "radartrading_inspect_trade_xray":
        _reject_unknown_keys(args, {"manifest_path", "flow_id", "outcome_filter", "limit"}, name)
        mp = _resolve_path_arg(args.get("manifest_path"), base_root, "manifest_path")
        raw_fid = args.get("flow_id")
        fid_opt = str(raw_fid).strip().upper() if (raw_fid is not None and str(raw_fid).strip()) else None
        outcome_filter = str(args["outcome_filter"]) if ("outcome_filter" in args and args["outcome_filter"] is not None) else "SL"
        limit = _coerce_int(args["limit"], "limit") if ("limit" in args and args["limit"] is not None) else 5
        return inspect_trade_xray(
            mp,
            flow_id=fid_opt,
            outcome_filter=outcome_filter,
            limit=limit,
            root_dir=base_root,
        )

    if name == "radartrading_apply_verified_update":
        _reject_unknown_keys(
            args,
            {
                "flow_id",
                "updates",
                "baseline_manifest",
                "candidate_manifest",
                "require_ab_pass",
                "hot_reload",
                "api_url",
                "override_parity_lock_reason",
            },
            name,
        )
        raw_fid = args.get("flow_id")
        if raw_fid is None or not str(raw_fid).strip():
            raise ValueError("Missing required parameter: 'flow_id'.")
        updates = args.get("updates")
        if not isinstance(updates, dict) or not updates:
            raise ValueError("Parameter 'updates' must be a non-empty JSON object.")
        base_mp = (
            _resolve_path_arg(args["baseline_manifest"], base_root, "baseline_manifest")
            if args.get("baseline_manifest")
            else None
        )
        cand_mp = (
            _resolve_path_arg(args["candidate_manifest"], base_root, "candidate_manifest")
            if args.get("candidate_manifest")
            else None
        )
        req_ab = (
            _coerce_bool(args["require_ab_pass"], "require_ab_pass")
            if ("require_ab_pass" in args and args["require_ab_pass"] is not None)
            else True
        )
        do_hot_reload = (
            _coerce_bool(args["hot_reload"], "hot_reload")
            if ("hot_reload" in args and args["hot_reload"] is not None)
            else True
        )
        api_url_opt = str(args["api_url"]).strip() if args.get("api_url") else None
        override_lock_opt = (
            str(args["override_parity_lock_reason"]).strip()
            if args.get("override_parity_lock_reason")
            else None
        )
        return apply_verified_flow_update(
            str(raw_fid).strip().upper(),
            updates,
            baseline_manifest=base_mp,
            candidate_manifest=cand_mp,
            require_ab_pass=req_ab,
            root_dir=base_root,
            hot_reload=do_hot_reload,
            api_url=api_url_opt,
            override_parity_lock_reason=override_lock_opt,
        )

    if name == "radartrading_run_parity_drift_audit":
        _reject_unknown_keys(
            args,
            {"manifest_path", "flows", "data_dir", "write_reports", "out_json", "out_md"},
            name,
        )
        mp = _resolve_path_arg(args.get("manifest_path"), base_root, "manifest_path")
        raw_flows = args.get("flows")
        if raw_flows is not None and not isinstance(raw_flows, str):
            raise ValueError("Parameter 'flows' must be a comma-separated string.")
        flows_set = (
            {f.strip().upper() for f in str(raw_flows).split(",") if f.strip()}
            if (raw_flows is not None and str(raw_flows).strip())
            else None
        )
        eff_data_dir = (
            _resolve_path_arg(args["data_dir"], base_root, "data_dir")
            if args.get("data_dir")
            else None
        )
        out_json_p = (
            _resolve_path_arg(args["out_json"], base_root, "out_json")
            if args.get("out_json")
            else None
        )
        out_md_p = (
            _resolve_path_arg(args["out_md"], base_root, "out_md")
            if args.get("out_md")
            else None
        )
        write_rep = (
            _coerce_bool(args["write_reports"], "write_reports")
            if ("write_reports" in args and args["write_reports"] is not None)
            else False
        )
        return run_parity_drift_audit(
            manifest_path=mp,
            root_dir=base_root,
            data_dir=eff_data_dir,
            flows=flows_set,
            out_json=out_json_p,
            out_md=out_md_p,
            write_reports=write_rep,
        )

    if name == "radartrading_compare_manifests":
        _reject_unknown_keys(args, {"baseline_manifest", "candidate_manifest", "flows"}, name)
        base_mp = _resolve_path_arg(args.get("baseline_manifest"), base_root, "baseline_manifest")
        cand_mp = _resolve_path_arg(args.get("candidate_manifest"), base_root, "candidate_manifest")
        raw_flows = args.get("flows")
        if raw_flows is not None and not isinstance(raw_flows, str):
            raise ValueError("Parameter 'flows' must be a comma-separated string.")
        flows_set = (
            {f.strip().upper() for f in str(raw_flows).split(",") if f.strip()}
            if (raw_flows is not None and str(raw_flows).strip())
            else None
        )
        return compare_manifests_programmatic(base_mp, cand_mp, flows=flows_set)

    if name == "radartrading_run_backtest":
        _reject_unknown_keys(
            args,
            {
                "flows",
                "symbols",
                "days",
                "since_vn",
                "until_vn",
                "full",
                "compare_db",
                "seed_carry_from_db",
                "manifest_dir",
                "timeout_sec",
                "reuse_cached_manifest",
                "max_cache_age_hours",
            },
            name,
        )
        reuse_cache = (
            _coerce_bool(args["reuse_cached_manifest"], "reuse_cached_manifest")
            if args.get("reuse_cached_manifest") is not None
            else False
        )
        max_cache_age = (
            _coerce_float(args["max_cache_age_hours"], "max_cache_age_hours")
            if args.get("max_cache_age_hours") is not None
            else 12.0
        )
        if max_cache_age <= 0.0:
            raise ValueError("Parameter 'max_cache_age_hours' must be > 0.")

        if reuse_cache and not bool(args.get("compare_db")):
            want_flows_cache = (
                [f.strip().upper() for f in str(args["flows"]).split(",") if f.strip()]
                if (args.get("flows") is not None and str(args["flows"]).strip())
                else None
            )
            want_syms_cache = (
                [s.strip() for s in str(args["symbols"]).split(",") if s.strip()]
                if (args.get("symbols") is not None and str(args["symbols"]).strip())
                else None
            )
            want_full_cache: bool = (
                _coerce_bool(args["full"], "full") if args.get("full") is not None else False
            )
            want_carry_cache: bool = (
                _coerce_bool(args["seed_carry_from_db"], "seed_carry_from_db")
                if args.get("seed_carry_from_db") is not None
                else False
            )
            want_start_cache: str | None = None
            want_end_cache: str | None = None
            cache_window_valid = True
            if args.get("since_vn") is not None and str(args["since_vn"]).strip() and not want_full_cache:
                raw_svn = str(args["since_vn"]).strip()
                for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                    try:
                        dt_vn = datetime.strptime(raw_svn, fmt).replace(tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
                        want_start_cache = dt_vn.astimezone(timezone.utc).isoformat()
                        break
                    except ValueError:
                        continue
                if want_start_cache is None:
                    cache_window_valid = False
            elif args.get("days") is not None and not want_full_cache:
                d_val = _coerce_float(args["days"], "days")
                if d_val <= 0.0:
                    raise ValueError("Parameter 'days' must be > 0.")
                want_start_cache = (datetime.now(timezone.utc) - timedelta(days=d_val)).isoformat()

            if args.get("until_vn") is not None and str(args["until_vn"]).strip() and not want_full_cache:
                raw_uvn = str(args["until_vn"]).strip()
                for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                    try:
                        dt_end_vn = datetime.strptime(raw_uvn, fmt).replace(tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
                        want_end_cache = dt_end_vn.astimezone(timezone.utc).isoformat()
                        break
                    except ValueError:
                        continue
                if want_end_cache is None:
                    cache_window_valid = False

            eff_cfg_hash: str | None = None
            roster_flows_map: dict[str, Any] = {}
            try:
                roster_now = get_flows_roster_ssot(root_dir=base_root)
                eff_cfg_hash = str((roster_now.get("effective_config") or {}).get("config_hash") or "") or None
                if isinstance(roster_now.get("flows"), dict):
                    roster_flows_map = roster_now["flows"]
            except Exception:
                eff_cfg_hash = None
            if want_flows_cache is None and want_syms_cache is None and roster_flows_map:
                want_flows_cache = sorted(str(k).upper() for k in roster_flows_map.keys())
            cached_hit = (
                agent_bus.find_cached_manifest(
                    base_root,
                    config_sha256=eff_cfg_hash,
                    flows=want_flows_cache,
                    symbols=want_syms_cache,
                    start_utc=want_start_cache,
                    end_utc=want_end_cache,
                    full=want_full_cache,
                    seed_carry_from_db=want_carry_cache,
                    require_unrestricted_when_no_filter=(want_flows_cache is None and want_syms_cache is None),
                    max_age_hours=max_cache_age,
                )
                if cache_window_valid
                else None
            )
            if cached_hit is not None:
                hit_file = Path(str(cached_hit["abs_path"]))
                hit_payload = json.loads(hit_file.read_text(encoding="utf-8"))
                return {
                    "ok": True,
                    "cached": True,
                    "manifest_path": str(hit_file),
                    "run_id": hit_payload.get("run_id"),
                    "generated_at_utc": hit_payload.get("generated_at_utc"),
                    "start_utc": hit_payload.get("start_utc"),
                    "config_sha256": hit_payload.get("config_sha256"),
                    "effective_config": hit_payload.get("effective_config"),
                    "trade_count": len(hit_payload.get("trades") or []),
                    "execution_source_split": hit_payload.get("execution_source_split"),
                    "portfolio_replay": hit_payload.get("portfolio_replay"),
                }

        script_path = (base_root / "scripts" / "backtest_live_parity.py").resolve()
        if not script_path.exists():
            raise FileNotFoundError(f"Backtest script not found: {script_path}")

        eff_manifest_dir = (
            _resolve_path_arg(args["manifest_dir"], base_root, "manifest_dir")
            if args.get("manifest_dir")
            else (base_root / "data" / "backtest_runs").resolve()
        )
        eff_manifest_dir.mkdir(parents=True, exist_ok=True)
        before_files = {p.resolve() for p in eff_manifest_dir.glob("run_*.json")}

        cmd: list[str] = [sys.executable, str(script_path), "--manifest-dir", str(eff_manifest_dir)]
        if args.get("flows") is not None and str(args["flows"]).strip():
            cmd.extend(["--flows", str(args["flows"]).strip()])
        if args.get("symbols") is not None and str(args["symbols"]).strip():
            cmd.extend(["--symbols", str(args["symbols"]).strip()])
        if args.get("days") is not None:
            days_val = _coerce_float(args["days"], "days")
            if days_val <= 0.0:
                raise ValueError("Parameter 'days' must be > 0.")
            cmd.extend(["--days", str(days_val)])
        if args.get("until_vn") is not None and str(args["until_vn"]).strip():
            raise ValueError(
                "Parameter 'until_vn' cannot be enforced on backtest cache miss because scripts/backtest_live_parity.py does not accept --until-vn."
            )
        if args.get("since_vn") is not None and str(args["since_vn"]).strip():
            cmd.extend(["--since-vn", str(args["since_vn"]).strip()])
        if args.get("full") is not None and _coerce_bool(args["full"], "full"):
            cmd.append("--full")
        if args.get("compare_db") is not None and _coerce_bool(args["compare_db"], "compare_db"):
            cmd.append("--compare-db")
        if args.get("seed_carry_from_db") is not None and _coerce_bool(args["seed_carry_from_db"], "seed_carry_from_db"):
            cmd.append("--seed-carry-from-db")

        timeout_sec = _coerce_int(args["timeout_sec"], "timeout_sec") if ("timeout_sec" in args and args["timeout_sec"] is not None) else 300
        if timeout_sec < 10:
            raise ValueError("Parameter 'timeout_sec' must be >= 10.")

        sub_env = dict(os.environ)
        sub_env["RADARTRADING_ROOT"] = str(base_root)
        sub_env["RADAR_WORKSPACE_DIR"] = str(base_root)
        proc = subprocess.run(
            cmd,
            cwd=str(base_root),
            env=sub_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout_sec,
            check=False,
        )
        if proc.returncode != 0:
            err_tail = (proc.stderr or proc.stdout or "").strip()[-800:]
            raise RuntimeError(f"Backtest failed (exit_code={proc.returncode}): {err_tail}")

        after_files = [p.resolve() for p in eff_manifest_dir.glob("run_*.json")]
        new_files = [p for p in after_files if p not in before_files]
        candidates = new_files if new_files else after_files
        if not candidates:
            raise FileNotFoundError(f"Backtest finished without creating a manifest in {eff_manifest_dir}")
        manifest_file = sorted(candidates, key=lambda p: p.stat().st_mtime)[-1]
        payload = json.loads(manifest_file.read_text(encoding="utf-8"))
        return {
            "ok": True,
            "manifest_path": str(manifest_file),
            "run_id": payload.get("run_id"),
            "generated_at_utc": payload.get("generated_at_utc"),
            "start_utc": payload.get("start_utc"),
            "config_sha256": payload.get("config_sha256"),
            "effective_config": payload.get("effective_config"),
            "trade_count": len(payload.get("trades") or []),
            "execution_source_split": payload.get("execution_source_split"),
            "portfolio_replay": payload.get("portfolio_replay"),
        }

    if name == "radartrading_bus_digest":
        _reject_unknown_keys(args, {"allow_stale"}, name)
        allow = _coerce_bool(args["allow_stale"], "allow_stale") if args.get("allow_stale") is not None else False
        return agent_bus.load_digest(base_root, allow_stale=allow)

    if name == "radartrading_bus_flow_cards":
        _reject_unknown_keys(args, {"flows", "allow_stale"}, name)
        raw_flows = args.get("flows")
        if not isinstance(raw_flows, str) or not raw_flows.strip():
            raise ValueError("Parameter 'flows' must be a non-empty comma-separated string.")
        allow = _coerce_bool(args["allow_stale"], "allow_stale") if args.get("allow_stale") is not None else False
        flows_list = [f.strip().upper() for f in raw_flows.split(",") if f.strip()]
        return agent_bus.load_cards(base_root, flows_list, allow_stale=allow)

    if name == "radartrading_bus_detail":
        _reject_unknown_keys(args, {"flow", "section"}, name)
        raw_fid = args.get("flow")
        section = args.get("section")
        if not isinstance(raw_fid, str) or not raw_fid.strip():
            raise ValueError("Missing required parameter: 'flow'.")
        if section not in agent_bus.DETAIL_SECTIONS:
            raise ValueError(f"Parameter 'section' must be one of {', '.join(agent_bus.DETAIL_SECTIONS)}.")
        out = agent_bus.detail(base_root, raw_fid, section)
        return {"flow": raw_fid.strip().upper(), "section": section, "data": out}

    if name == "radartrading_bus_tasks":
        _reject_unknown_keys(args, {"status", "flow"}, name)
        status = str(args.get("status") or "OPEN")
        flow = str(args["flow"]).strip() if args.get("flow") else None
        return {"tasks": agent_bus.task_list(base_root, status=status, flow=flow)}

    if name == "radartrading_boss_audit":
        _reject_unknown_keys(args, {"days"}, name)
        days_val = _coerce_int(args["days"], "days") if args.get("days") is not None else 30
        if days_val < 1:
            raise ValueError("Parameter 'days' must be >= 1.")
        return audit_boss_operations(root_dir=base_root, days=days_val)

    if name == "radartrading_boss_pit_payload":
        _reject_unknown_keys(
            args,
            {
                "flow_id",
                "symbol",
                "as_of",
                "enable_external_positioning",
                "include_candles",
                "invoke_agy",
                "model",
            },
            name,
        )
        fid = str(args["flow_id"]).strip().upper() if args.get("flow_id") else None
        sym = str(args["symbol"]).strip() if args.get("symbol") else None
        if not fid and not sym:
            raise ValueError("Must provide either 'flow_id' or 'symbol'.")
        ext_pos = (
            _coerce_bool(args["enable_external_positioning"], "enable_external_positioning")
            if args.get("enable_external_positioning") is not None
            else False
        )
        inc_candles = (
            _coerce_bool(args["include_candles"], "include_candles")
            if args.get("include_candles") is not None
            else False
        )
        do_agy = (
            _coerce_bool(args["invoke_agy"], "invoke_agy")
            if args.get("invoke_agy") is not None
            else False
        )
        model_opt = str(args["model"]).strip() if args.get("model") else None
        return build_pit_boss_payload(
            root_dir=base_root,
            flow_id=fid,
            symbol=sym,
            as_of=args.get("as_of"),
            enable_external_positioning=ext_pos,
            include_candles=inc_candles,
            invoke_agy=do_agy,
            model=model_opt,
        )

    if name == "radartrading_boss_replay":
        _reject_unknown_keys(
            args,
            {
                "source",
                "manifest_path",
                "flows",
                "days",
                "limit",
                "horizon_hours",
                "enable_external_positioning",
                "invoke_agy",
                "model",
            },
            name,
        )
        src = str(args.get("source") or "boss_reviews").strip().lower()
        if src not in ("boss_reviews", "manifest"):
            raise ValueError("Parameter 'source' must be 'boss_reviews' or 'manifest'.")
        mp_opt = (
            _resolve_path_arg(args["manifest_path"], base_root, "manifest_path")
            if args.get("manifest_path")
            else None
        )
        if src == "manifest" and mp_opt is None:
            raise ValueError("Missing required parameter 'manifest_path' when source='manifest'.")
        raw_flows = args.get("flows")
        if raw_flows is not None and not isinstance(raw_flows, str):
            raise ValueError("Parameter 'flows' must be a comma-separated string.")
        flows_set = (
            {f.strip().upper() for f in str(raw_flows).split(",") if f.strip()}
            if (raw_flows is not None and str(raw_flows).strip())
            else None
        )
        days_val = _coerce_int(args["days"], "days") if args.get("days") is not None else 30
        limit_val = _coerce_int(args["limit"], "limit") if args.get("limit") is not None else 15
        horizon_val = _coerce_float(args["horizon_hours"], "horizon_hours") if args.get("horizon_hours") is not None else 12.0
        if days_val < 1 or limit_val < 1 or horizon_val <= 0:
            raise ValueError("Parameters 'days' >= 1, 'limit' >= 1, and 'horizon_hours' > 0 are required.")
        ext_pos = (
            _coerce_bool(args["enable_external_positioning"], "enable_external_positioning")
            if args.get("enable_external_positioning") is not None
            else False
        )
        do_agy = (
            _coerce_bool(args["invoke_agy"], "invoke_agy")
            if args.get("invoke_agy") is not None
            else False
        )
        model_opt = str(args["model"]).strip() if args.get("model") else None
        return run_boss_replay_harness(
            root_dir=base_root,
            source=src,
            manifest_path=mp_opt,
            flows=flows_set,
            days=days_val,
            limit=limit_val,
            horizon_hours=horizon_val,
            enable_external_positioning=ext_pos,
            invoke_agy=do_agy,
            model=model_opt,
        )

    raise ValueError(f"Unhandled tool: {name!r}")


def _jsonrpc_result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": result,
    }


def _jsonrpc_error(req_id: Any, code: int, message: str, data: Any = None) -> dict[str, Any]:
    err: dict[str, Any] = {
        "code": int(code),
        "message": str(message),
    }
    if data is not None:
        err["data"] = data
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": err,
    }


def handle_jsonrpc_message(
    msg: Any,
    *,
    root_dir: Path | None = None,
) -> dict[str, Any] | None:
    if not isinstance(msg, dict):
        return _jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")

    is_notification = "id" not in msg
    req_id = msg.get("id")
    if not is_notification:
        if isinstance(req_id, bool) or (
            req_id is not None
            and not isinstance(req_id, (str, int, float))
        ) or (isinstance(req_id, float) and not math.isfinite(req_id)):
            return _jsonrpc_error(None, -32600, "Invalid Request: 'id' must be string, number, or null.")
    if "jsonrpc" in msg and msg.get("jsonrpc") != "2.0":
        return None if is_notification else _jsonrpc_error(req_id, -32600, "Invalid Request: 'jsonrpc' must be '2.0'.")
    method = msg.get("method")

    if not isinstance(method, str) or not method.strip():
        if is_notification:
            return None
        return _jsonrpc_error(req_id, -32600, "Invalid Request: 'method' must be a non-empty string.")

    if is_notification or method.startswith("notifications/"):
        if is_notification:
            return None

    params = msg.get("params")
    if params is not None and not isinstance(params, dict):
        return _jsonrpc_error(req_id, -32602, "Invalid params: 'params' must be an object.")
    params_dict: dict[str, Any] = params or {}

    if method == "initialize":
        req_ver = str(params_dict.get("protocolVersion") or "").strip()
        negotiated = req_ver if req_ver in SUPPORTED_PROTOCOL_VERSIONS else DEFAULT_PROTOCOL_VERSION
        return _jsonrpc_result(
            req_id,
            {
                "protocolVersion": negotiated,
                "capabilities": {
                    "tools": {},
                },
                "serverInfo": {
                    "name": SERVER_NAME,
                    "version": SERVER_VERSION,
                },
            },
        )

    if method == "ping":
        return _jsonrpc_result(req_id, {})

    if method == "tools/list":
        return _jsonrpc_result(req_id, {"tools": TOOL_DEFINITIONS})

    if method == "tools/call":
        tool_name = params_dict.get("name")
        if not isinstance(tool_name, str) or not tool_name.strip():
            return _jsonrpc_error(req_id, -32602, "Invalid params: tool 'name' must be a non-empty string.")
        raw_args = params_dict.get("arguments")
        if raw_args is not None and not isinstance(raw_args, dict):
            return _jsonrpc_error(req_id, -32602, "Invalid params: tool 'arguments' must be an object.")
        try:
            with contextlib.redirect_stdout(sys.stderr):
                res = execute_mcp_tool(tool_name, raw_args or {}, root_dir=root_dir)
            return _jsonrpc_result(
                req_id,
                {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(res, ensure_ascii=False, indent=2),
                        }
                    ],
                    "isError": False,
                },
            )
        except (ValueError, RuntimeError, FileNotFoundError, OSError, KeyError, TypeError) as exc:
            err_payload = {
                "ok": False,
                "tool": tool_name,
                "error_type": type(exc).__name__,
                "error": str(exc),
            }
            return _jsonrpc_result(
                req_id,
                {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                        }
                    ],
                    "isError": True,
                },
            )
        except Exception as exc:
            err_payload = {
                "ok": False,
                "tool": tool_name,
                "error_type": type(exc).__name__,
                "error": str(exc),
            }
            return _jsonrpc_result(
                req_id,
                {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                        }
                    ],
                    "isError": True,
                },
            )

    return _jsonrpc_error(req_id, -32601, f"Method not found: {method}")


def _configure_utf8_stdio() -> tuple[Any, Any]:
    for stream, kwargs in (
        (sys.stdin, {"encoding": "utf-8", "errors": "replace"}),
        (sys.stdout, {"encoding": "utf-8", "newline": "\n"}),
        (sys.stderr, {"encoding": "utf-8", "errors": "replace"}),
    ):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(**kwargs)
            except Exception:
                pass
    return sys.stdin, sys.stdout


def serve_stdio(*, root_dir: Path | None = None, in_stream: io.TextIOBase | None = None, out_stream: io.TextIOBase | None = None) -> int:
    if in_stream is None or out_stream is None:
        std_in, std_out = _configure_utf8_stdio()
        reader = in_stream or std_in
        writer = out_stream or std_out
    else:
        reader = in_stream
        writer = out_stream

    for raw_line in reader:
        line = raw_line.strip()
        if not line:
            continue
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError as exc:
            err_resp = _jsonrpc_error(None, -32700, f"Parse error: {exc.msg}")
            writer.write(json.dumps(err_resp, ensure_ascii=False) + "\n")
            writer.flush()
            continue

        if isinstance(parsed, list):
            if not parsed:
                err_resp = _jsonrpc_error(None, -32600, "Invalid Request: empty batch.")
                writer.write(json.dumps(err_resp, ensure_ascii=False) + "\n")
                writer.flush()
                continue
            batch_responses = []
            for item in parsed:
                resp_item = handle_jsonrpc_message(item, root_dir=root_dir)
                if resp_item is not None:
                    batch_responses.append(resp_item)
            if batch_responses:
                writer.write(json.dumps(batch_responses, ensure_ascii=False) + "\n")
                writer.flush()
            continue

        response = handle_jsonrpc_message(parsed, root_dir=root_dir)
        if response is not None:
            writer.write(json.dumps(response, ensure_ascii=False) + "\n")
            writer.flush()

    return 0


def run_cli_mode(
    tool_name: str,
    raw_args_json: str,
    *,
    root_dir: Path | None = None,
    out_stream: Any = None,
) -> int:
    if out_stream is None:
        _, out_stream = _configure_utf8_stdio()
    try:
        parsed_args = json.loads(raw_args_json) if raw_args_json.strip() else {}
    except json.JSONDecodeError as exc:
        err_obj = {
            "ok": False,
            "tool": tool_name,
            "error_type": "JSONDecodeError",
            "error": f"Invalid --args JSON: {exc}",
        }
        out_stream.write(json.dumps(err_obj, ensure_ascii=False, indent=2) + "\n")
        out_stream.flush()
        return 1

    if not isinstance(parsed_args, dict):
        err_obj = {
            "ok": False,
            "tool": tool_name,
            "error_type": "ValueError",
            "error": "--args must decode to a JSON object.",
        }
        out_stream.write(json.dumps(err_obj, ensure_ascii=False, indent=2) + "\n")
        out_stream.flush()
        return 1

    try:
        with contextlib.redirect_stdout(sys.stderr):
            res = execute_mcp_tool(tool_name, parsed_args, root_dir=root_dir)
        out_stream.write(json.dumps(res, ensure_ascii=False, indent=2) + "\n")
        out_stream.flush()
        return 0
    except Exception as exc:
        err_obj = {
            "ok": False,
            "tool": tool_name,
            "error_type": type(exc).__name__,
            "error": str(exc),
        }
        out_stream.write(json.dumps(err_obj, ensure_ascii=False, indent=2) + "\n")
        out_stream.flush()
        return 1


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="radartrading_mcp.py")
    parser.add_argument("--root-dir", default=None)
    parser.add_argument("--cli", default=None, metavar="TOOL_NAME")
    parser.add_argument("--args", default="{}", dest="tool_args")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    eff_root = Path(args.root_dir).resolve() if args.root_dir else None
    if args.cli:
        return run_cli_mode(str(args.cli), str(args.tool_args), root_dir=eff_root)
    return serve_stdio(root_dir=eff_root)


if __name__ == "__main__":
    raise SystemExit(main())
