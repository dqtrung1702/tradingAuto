from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.routine_state import evaluate_all_flows_promotion


def _fmt(val: float | None, nd: int = 2) -> str:
    if val is None or (isinstance(val, float) and (math.isnan(val) or math.isinf(val))):
        return "-"
    return f"{val:.{nd}f}"


def _format_stats_cell(st: dict[str, Any], *, include_dd: bool = False) -> str:
    n = int(st.get("n") or 0)
    if n <= 0:
        return "0 lệnh"
    wr = f"{_fmt(st.get('wr'), 1)}%"
    pf = _fmt(st.get("pf"))
    net_usc = float(st.get("net_usc") or 0.0)
    if include_dd:
        dd_usc = float(st.get("max_dd_usd") or 0.0) * 100.0
        return f"{n} • {wr} • {pf} • -{dd_usc:.0f} • {net_usc:+.0f} USC"
    return f"{n} • {wr} • {pf} • {net_usc:+.0f} USC"


def render_markdown(report: dict[str, Any]) -> str:
    days = int(report.get("window_days") or 30)
    gen_vn = str(report.get("generated_at_vn") or "")
    counts = dict(report.get("summary_counts") or {})
    promotes = list(report.get("promote_candidates") or [])
    demotes = list(report.get("demote_alerts") or [])
    drifts = list(report.get("creeping_sl_alerts") or [])
    scorecard = list(report.get("scorecard") or [])

    lines: list[str] = [
        f"# DAILY FLOW PROMOTION & DEMOTION AUDIT ({days}D) — RADARTRADING",
        f"- Thời điểm kiểm định: `{gen_vn}` | Tổng luồng: `{report.get('total_flows', 0)}` | Chế độ: `100% Read-Only`",
        (
            f"- Tổng kết phán quyết: `PROMOTE={len(promotes)}` | `DEMOTE={len(demotes)}` | "
            f"`CREEPING_SL={len(drifts)}` | `KEEP_LIVE={counts.get('KEEP_LIVE', 0)}` | "
            f"`WARMUP_LIVE={counts.get('LIVE_WARMING_UP', 0)}` | "
            f"`KEEP_PAPER={counts.get('KEEP_IN_PAPER', 0)}` | "
            f"`ACCUM_PAPER={counts.get('ACCUMULATING_PAPER', 0)}` | "
            f"`OFF={counts.get('OFF', 0)}`"
        ),
        "",
        "## 1. Ứng viên Nâng lên LIVE (`PROMOTE_TO_LIVE`)",
    ]

    if promotes:
        for c in promotes:
            lines.append(
                f"- 🟢 **{c['symbol']} {c['flow_id']}** ({c['role']}): {c['note']} "
                f"(SL Drift: {c['sl_drift_badge']})"
            )
    else:
        lines.append("- _Không có luồng PAPER nào đạt đủ ngưỡng nâng lên LIVE._")

    lines.extend(["", "## 2. Cảnh báo Hạ xuống PAPER (`DEMOTE_TO_PAPER`)"])
    if demotes:
        for c in demotes:
            lines.append(
                f"- 🔴 **{c['symbol']} {c['flow_id']}** ({c['role']}): {c['note']} "
                f"(SL Drift: {c['sl_drift_badge']})"
            )
    else:
        lines.append("- _Không có luồng LIVE nào chạm ngưỡng hạ xuống PAPER._")

    lines.extend(["", "## 3. Cảnh báo Suy thoái SL sớm (`CREEPING_SL_DRIFT`)"])
    if drifts:
        for c in drifts:
            dr = c["sl_drift"]
            lines.append(
                f"- 📉 **{c['symbol']} {c['flow_id']} ({c['configured_mode']})**: "
                f"SL gốc tăng từ `{dr['prior_sl_pct']:.0f}%` lên `{dr['tail_sl_pct']:.0f}%` "
                f"(`{dr['daily_sl_slope_pct_per_day']:+.1f}%/ngày`, chuỗi cuối `{dr['tail_sl_trade_streak']}` lệnh)."
            )
    else:
        lines.append("- _Không phát hiện luồng nào có CREEPING_SL_DRIFT._")

    lines.extend([
        "",
        f"## 4. Bảng điểm Chi tiết ({days} ngày gần nhất)",
        "| Mã & Luồng | Mode | Live (n • WR • PF • Net) | Paper (n • WR • PF • MaxDD • Net) | SL Drift | Phán quyết |",
        "|:---:|:---:|:---:|:---:|:---:|:---:|",
    ])
    for c in scorecard:
        lines.append(
            f"| {c['symbol']} {c['flow_id']} | {c['configured_mode']} | "
            f"{_format_stats_cell(c['live_stats'])} | "
            f"{_format_stats_cell(c['paper_stats'], include_dd=True)} | "
            f"{c['sl_drift_badge']} | {c['badge']} |"
        )
    lines.append("")
    return "\n".join(lines)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Đánh giá hàng ngày các luồng nâng lên LIVE hoặc hạ xuống PAPER (100% Read-Only)."
    )
    parser.add_argument("--days", type=int, default=30, help="Cửa sổ đánh giá tính theo ngày (mặc định: 30).")
    parser.add_argument("--json", action="store_true", help="Xuất kết quả dạng JSON ra stdout.")
    parser.add_argument(
        "--out",
        type=Path,
        default=ROOT / "reports" / "daily_flow_promotion_latest.md",
        help="Đường dẫn ghi file báo cáo Markdown.",
    )
    parser.add_argument(
        "--out-json",
        type=Path,
        default=ROOT / "data" / "agent_bus" / "inputs" / "promotion_latest.json",
        help="Đường dẫn ghi JSON máy đọc cho Agent Bus.",
    )
    parser.add_argument("--no-write", action="store_true", help="Không ghi file báo cáo ra đĩa.")
    return parser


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
            except PermissionError as exc:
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


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    args = build_arg_parser().parse_args(argv)
    settings = get_settings()
    report = evaluate_all_flows_promotion(
        days=args.days,
        root_dir=ROOT,
        live_db_path=Path(settings.paper_db_path),
    )
    md_text = render_markdown(report)
    if not args.no_write and args.out is not None:
        _atomic_write_text(Path(args.out), md_text)
    if not args.no_write and args.out_json is not None:
        _atomic_write_text(Path(args.out_json), json.dumps(report, indent=1, ensure_ascii=False, default=str))
    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print(md_text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
