from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))


def _load_tuning_common():
    import tuning_common as _tc

    return _tc.DEFAULT_WINDOW_DAYS, _tc.LIVE_SYMBOLS, _tc.ROOT


DEFAULT_WINDOW_DAYS, LIVE_SYMBOLS, ROOT = _load_tuning_common()
PY = sys.executable


def _child_env() -> dict[str, str]:
    return {**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}


def run(cmd: list[str]) -> int:
    print(f"$ {' '.join(cmd)}", flush=True)
    return subprocess.call(cmd, cwd=ROOT, env=_child_env())


def main() -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser(description="Pipeline dữ liệu & tinh chỉnh tham số SMC Swing Intraday (2 tuần = 14 ngày).")
    parser.add_argument("--days", type=int, default=DEFAULT_WINDOW_DAYS, help="Cửa sổ dữ liệu cuốn chiếu (mặc định 14 ngày = 2 tuần).")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--skip-backfill", action="store_true")
    parser.add_argument("--no-purge", action="store_true", help="Bỏ qua dọn tick cũ sau khi xuất báo cáo.")
    args = parser.parse_args()
    if int(args.days) <= 0:
        print(f"[!] --days phải > 0 (nhận {args.days}).", file=sys.stderr)
        return 1
    symbols: list[str] = []
    seen_syms: set[str] = set()
    for raw_s in args.symbols.split(","):
        s = raw_s.strip()
        if s and s.upper() not in seen_syms:
            seen_syms.add(s.upper())
            symbols.append(s)
    if not symbols:
        print("[!] Danh sách --symbols rỗng.", file=sys.stderr)
        return 1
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
    except Exception as exc:
        print(f"[!] Bỏ qua làm mới nhanh regime_volatility: {exc}", flush=True)

    failed = []
    batch_size = 3
    env = _child_env()
    for i in range(0, len(symbols), batch_size):
        procs: list[tuple[str, subprocess.Popen]] = []
        try:
            for sym in symbols[i : i + batch_size]:
                cmd = [PY, "-u", "scripts/tuning_build_dataset.py", "--symbol", sym, "--days", str(args.days)]
                if args.full:
                    cmd.append("--full")
                print(f"$ {' '.join(cmd)}", flush=True)
                procs.append((sym, subprocess.Popen(cmd, cwd=ROOT, env=env)))
            failed.extend(sym for sym, p in procs if p.wait() != 0)
        except BaseException:
            for _, p in procs:
                if p.poll() is None:
                    p.terminate()
            for _, p in procs:
                try:
                    p.wait(timeout=5)
                except Exception:
                    pass
            raise
    if failed:
        print(f"[!] Build dataset lỗi cho: {failed}. Dừng pipeline fail-closed.", flush=True)
        return 1

    rc = run([PY, "scripts/tuning_report.py", "--days", str(args.days), "--symbols", ",".join(symbols)])

    if rc == 0 and not args.no_purge:
        try:
            from app.config import get_settings
            from scripts.purge_old_data import purge_old_reports, purge_parquet_ticks

            settings = get_settings()
            keep_days = int(getattr(settings, "retention_days", 366) or 366)
            pq_path = Path(settings.parquet_dir)
            if not pq_path.is_absolute():
                pq_path = ROOT / pq_path
            purge_parquet_ticks(str(pq_path), days=keep_days, root_dir=ROOT)
            purge_old_reports(str(ROOT / "reports"), days=30, root_dir=ROOT)
        except Exception as exc:
            print(f"[!] Bỏ qua lỗi auto-purge: {exc}")

    print(f"\nHoàn tất toàn bộ pipeline sau {time.time() - started:.0f}s.")
    return rc


if __name__ == "__main__":
    sys.exit(main())
