from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sys
from typing import Any

WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
if str(WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT))

from app.configs import LIVE_SYMBOLS
from tools.radartrading_ops.boss_ops import (
    audit_boss_operations,
    build_pit_boss_payload,
    refresh_boss_external_feeds,
    run_boss_replay_harness,
)


def _format_audit_markdown(rep: dict[str, Any]) -> str:
    tel = rep.get("review_telemetry") or {}
    veto = rep.get("veto_counterfactual") or {}
    p_acc = rep.get("paper_account") or {}
    sc = tel.get("score_stats") or {}
    lines = [
        f"# Boss AI Operational Audit ({rep.get('window_days')}d)",
        "",
        f"- Reviews hợp lệ: `{tel.get('valid_reviews', 0)}` (lỗi CLI/gate: `{tel.get('error_count', 0)}`)",
        f"- Quyết định: `{tel.get('decisions', {})}` | Watch plans: `{tel.get('watch_plan_count', 0)}`",
        f"- Điểm tổng (Min / Avg / Median / Max): `{sc.get('min')} / {sc.get('avg')} / {sc.get('median')} / {sc.get('max')}`",
        f"- Trung bình nhóm điểm: `{tel.get('subscore_averages', {})}`",
        f"- Hiệu suất sử dụng thang điểm (%): `{tel.get('subscore_utilization_pct', {})}`",
        f"- Điểm nghẽn phát hiện: `{tel.get('bottlenecks', [])}`",
        f"- Paper Boss DB: balance=`{p_acc.get('balance')}`, closed=`{p_acc.get('closed_count')}`, WR=`{p_acc.get('winrate_pct')}%`, PF=`{p_acc.get('profit_factor')}`, net=`{p_acc.get('net_pnl')}`",
        f"- Đối chứng Veto vs Lệnh gốc: matched=`{veto.get('matched_count')}`, Saved SL=`{veto.get('saved_sl_count')}`, Missed Win=`{veto.get('missed_win_count')}`, Net Saved R=`{veto.get('net_saved_r')}R`",
    ]
    return "\n".join(lines) + "\n"


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="boss_review_harness")
    parser.add_argument("--root-dir", default=None)
    sub = parser.add_subparsers(dest="command", required=True)

    p_audit = sub.add_parser("audit")
    p_audit.add_argument("--days", type=int, default=30)
    p_audit.add_argument("--format", choices=("json", "md"), default="json")

    p_payload = sub.add_parser("payload")
    p_payload.add_argument("--flow", default=None)
    p_payload.add_argument("--symbol", default=None)
    p_payload.add_argument("--as-of", default=None)
    p_payload.add_argument("--external-positioning", action="store_true")
    p_payload.add_argument("--no-candles", action="store_true")
    p_payload.add_argument("--invoke-agy", action="store_true")
    p_payload.add_argument("--model", default=None)

    p_replay = sub.add_parser("replay")
    p_replay.add_argument("--source", choices=("boss_reviews", "manifest"), default="boss_reviews")
    p_replay.add_argument("--manifest", default=None)
    p_replay.add_argument("--flows", default=None)
    p_replay.add_argument("--days", type=int, default=30)
    p_replay.add_argument("--limit", type=int, default=15)
    p_replay.add_argument("--horizon-hours", type=float, default=12.0)
    p_replay.add_argument("--external-positioning", action="store_true")
    p_replay.add_argument("--invoke-agy", action="store_true")
    p_replay.add_argument("--model", default=None)
    p_replay.add_argument("--out-json", default=None)

    p_ext = sub.add_parser("refresh-external")
    p_ext.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))

    return parser


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    args = build_arg_parser().parse_args(argv)
    root_p = Path(args.root_dir).resolve() if args.root_dir else None

    if args.command == "audit":
        if int(args.days) < 1:
            raise ValueError("--days must be >= 1.")
        res = audit_boss_operations(root_dir=root_p, days=args.days)
        if args.format == "md":
            sys.stdout.write(_format_audit_markdown(res))
        else:
            sys.stdout.write(json.dumps(res, ensure_ascii=False, indent=2) + "\n")
        return 0 if res.get("ok", True) else 1

    if args.command == "payload":
        res = build_pit_boss_payload(
            root_dir=root_p,
            flow_id=args.flow,
            symbol=args.symbol,
            as_of=args.as_of,
            enable_external_positioning=bool(args.external_positioning),
            include_candles=not bool(args.no_candles),
            invoke_agy=bool(args.invoke_agy),
            model=args.model,
        )
        sys.stdout.write(json.dumps(res, ensure_ascii=False, indent=2) + "\n")
        return 0 if res.get("ok", True) else 1

    if args.command == "replay":
        if int(args.days) < 1:
            raise ValueError("--days must be >= 1.")
        if int(args.limit) < 1:
            raise ValueError("--limit must be >= 1.")
        if not math.isfinite(float(args.horizon_hours)) or float(args.horizon_hours) <= 0.0:
            raise ValueError("--horizon-hours must be finite > 0.")
        flows_set = (
            {f.strip().upper() for f in str(args.flows).split(",") if f.strip()}
            if args.flows
            else None
        )
        mp = Path(args.manifest).resolve() if args.manifest else None
        res = run_boss_replay_harness(
            root_dir=root_p,
            source=args.source,
            manifest_path=mp,
            flows=flows_set,
            days=args.days,
            limit=args.limit,
            horizon_hours=args.horizon_hours,
            enable_external_positioning=bool(args.external_positioning),
            invoke_agy=bool(args.invoke_agy),
            model=args.model,
        )
        out_txt = json.dumps(res, ensure_ascii=False, indent=2)
        if args.out_json:
            from tools.radartrading_ops.file_io import atomic_write_text

            out_p = Path(args.out_json).resolve()
            atomic_write_text(out_p, out_txt)
        sys.stdout.write(out_txt + "\n")
        return 0 if res.get("ok", True) else 1

    if args.command == "refresh-external":
        syms = [s.strip() for s in str(args.symbols or "").split(",") if s.strip()]
        res = refresh_boss_external_feeds(root_dir=root_p, symbols=syms)
        sys.stdout.write(json.dumps(res, ensure_ascii=False, indent=2) + "\n")
        return 0 if res.get("ok", False) else 1

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
