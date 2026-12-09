"""Lệnh DUY NHẤT cho automation tinh chỉnh tham số (cửa sổ 2 tuần = 14 ngày):
backfill -> build dataset song song -> báo cáo + khuyến nghị -> dọn tick cũ.

    .venv\\Scripts\\python.exe scripts/tuning_run.py              # chạy đủ pipeline (incremental, 14 ngày)
    .venv\\Scripts\\python.exe scripts/tuning_run.py --full       # build lại dataset 14 ngày từ đầu
    .venv\\Scripts\\python.exe scripts/tuning_run.py --skip-backfill   # không kéo MT5 (dùng nến sẵn có)

Kết quả: reports/tuning_report_latest.md  +  data/tuning/recommendations.json
Việc ÁP DỤNG tham số do trợ lý thực hiện bằng scripts/update_smc_params.py theo mục "TỔNG HỢP LỆNH ĐƯỢC PHÉP ÁP DỤNG".
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from tuning_common import DEFAULT_WINDOW_DAYS, LIVE_SYMBOLS, ROOT  # noqa: E402

PY = sys.executable


def run(cmd: list[str]) -> int:
    print(f"$ {' '.join(cmd)}", flush=True)
    return subprocess.call(cmd, cwd=ROOT)


def main() -> int:
    parser = argparse.ArgumentParser(description="Pipeline dữ liệu & tinh chỉnh tham số SMC Swing Intraday (2 tuần = 14 ngày).")
    parser.add_argument("--days", type=int, default=DEFAULT_WINDOW_DAYS, help="Cửa sổ dữ liệu cuốn chiếu (mặc định 14 ngày = 2 tuần).")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--skip-backfill", action="store_true")
    parser.add_argument("--no-purge", action="store_true", help="Bỏ qua dọn tick cũ sau khi xuất báo cáo.")
    args = parser.parse_args()
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    started = time.time()

    if not args.skip_backfill:
        rc = run([PY, "scripts/tuning_backfill.py", "--days", str(args.days), "--symbols", ",".join(symbols)])
        if rc != 0:
            print("[!] Backfill lỗi — dừng pipeline (không phân tích trên dữ liệu cũ khi chưa rõ lý do).")
            return rc

    try:
        from build_daily_liquidity_map import refresh_regime_volatility_in_map

        scales = refresh_regime_volatility_in_map(symbols)
        if scales:
            sc_txt = ", ".join(f"{k}={v:.2f}x" for k, v in scales.items())
            print(f"[✓] Đã đồng bộ Rolling ATR_15m Regime Scale: {sc_txt}", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"[!] Bỏ qua làm mới nhanh regime_volatility: {exc}", flush=True)

    procs = []
    for sym in symbols:
        cmd = [PY, "-u", "scripts/tuning_build_dataset.py", "--symbol", sym, "--days", str(args.days)]
        if args.full:
            cmd.append("--full")
        print(f"$ {' '.join(cmd)}", flush=True)
        procs.append((sym, subprocess.Popen(cmd, cwd=ROOT)))
    failed = [sym for sym, p in procs if p.wait() != 0]
    if failed:
        print(f"[!] Build dataset lỗi cho: {failed}. Báo cáo sẽ đánh dấu các symbol này là thiếu dữ liệu.")

    rc = run([PY, "scripts/tuning_report.py", "--days", str(args.days), "--symbols", ",".join(symbols)])

    if not args.no_purge:
        try:
            from app.config import get_settings
            from scripts.purge_old_data import purge_old_reports, purge_parquet_ticks
            settings = get_settings()
            purge_parquet_ticks(settings.parquet_dir, days=getattr(settings, "retention_days", 14))
            purge_old_reports("reports", days=30)
        except Exception as exc:  # noqa: BLE001
            print(f"[!] Bỏ qua lỗi auto-purge: {exc}")

    print(f"\nHoàn tất toàn bộ pipeline sau {time.time() - started:.0f}s.")
    return rc


if __name__ == "__main__":
    sys.exit(main())
