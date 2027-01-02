from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from app.config import get_settings
from app.ohlcv_store import ParquetOHLCVStore


def load_protected_journal_artifacts(
    root_dir: Path | str = ROOT_DIR,
    journal_path: Path | str | None = None,
) -> set[Path]:
    base_root = Path(root_dir).resolve()
    jp = Path(journal_path).resolve() if journal_path is not None else (base_root / "data" / "research" / "research_journal.jsonl")
    if not jp.exists():
        return set()
    protected: set[Path] = set()
    with jp.open("r", encoding="utf-8") as fh:
        for raw_line in fh:
            line = raw_line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError as exc:
                raise RuntimeError(f"Corrupt research_journal.jsonl line prevented safe purge: {exc}") from exc
            if not isinstance(obj, dict):
                continue
            arts = obj.get("artifacts")
            if not isinstance(arts, list):
                continue
            for art in arts:
                raw_art = str(art or "").strip()
                if not raw_art:
                    continue
                art_p = Path(raw_art)
                resolved_p = art_p.resolve() if art_p.is_absolute() else (base_root / art_p).resolve()
                protected.add(resolved_p)
    return protected


def is_path_protected_by_journal(target: Path | str, protected_artifacts: set[Path]) -> bool:
    resolved_target = Path(target).resolve()
    if resolved_target.suffix.lower() in (".sqlite3", ".db", ".jsonl"):
        return True
    if not protected_artifacts:
        return False
    for art in protected_artifacts:
        if resolved_target == art or resolved_target in art.parents or art in resolved_target.parents:
            return True
    return False


def purge_parquet_ticks(
    parquet_dir: str,
    days: int,
    dry_run: bool = False,
    protected_artifacts: set[Path] | None = None,
    root_dir: Path | str | None = None,
) -> Tuple[int, float]:
    if int(days) <= 0:
        return 0, 0.0
    cutoff = datetime.now(timezone.utc).date() - timedelta(days=int(days))
    removed_count = 0
    reclaimed_bytes = 0
    eff_root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
    protected = (
        protected_artifacts
        if protected_artifacts is not None
        else load_protected_journal_artifacts(eff_root)
    )

    if not os.path.isdir(parquet_dir):
        return 0, 0.0

    print(f"\n[1/4] Quét dữ liệu Tick Parquet trong '{parquet_dir}' (cũ hơn {days} ngày, trước {cutoff}):")
    symbols = sorted([d for d in os.listdir(parquet_dir) if os.path.isdir(os.path.join(parquet_dir, d))])

    for sym in symbols:
        sym_dir = os.path.join(parquet_dir, sym)
        sym_removed = 0
        sym_bytes = 0
        for fname in sorted(os.listdir(sym_dir)):
            if not fname.endswith(".parquet"):
                continue
            date_str = fname.replace(".parquet", "")
            try:
                file_date = datetime.strptime(date_str, "%Y%m%d").date()
            except ValueError:
                continue

            if file_date < cutoff:
                file_path = os.path.join(sym_dir, fname)
                if is_path_protected_by_journal(file_path, protected):
                    continue
                fsize = os.path.getsize(file_path)
                if not dry_run:
                    try:
                        os.remove(file_path)
                    except Exception as exc:
                        print(f"  ❌ Lỗi khi xóa {file_path}: {exc}")
                        continue
                    try:
                        os.remove(file_path + ".lock")
                    except OSError:
                        pass
                sym_removed += 1
                sym_bytes += fsize

        if sym_removed > 0:
            mb = sym_bytes / (1024 * 1024)
            action_tag = "[DRY-RUN SẼ XÓA]" if dry_run else "[ĐÃ XÓA]"
            print(f"  - {sym}: {action_tag} {sym_removed} file ({mb:.2f} MB)")
            removed_count += sym_removed
            reclaimed_bytes += sym_bytes
        else:
            print(f"  - {sym}: Đã sạch, không có file nào cũ hơn {days} ngày.")

    total_mb = reclaimed_bytes / (1024 * 1024)
    return removed_count, total_mb


def _dir_parquet_bytes(root_dir: str) -> int:
    if not os.path.isdir(root_dir):
        return 0
    total = 0
    for dirpath, _, filenames in os.walk(root_dir):
        for fn in filenames:
            if fn.endswith(".parquet"):
                try:
                    total += os.path.getsize(os.path.join(dirpath, fn))
                except OSError:
                    pass
    return total


def purge_old_ohlcv(
    ohlcv_dir: str,
    days: int = 732,
    min_bars: int = 500,
    dry_run: bool = False,
) -> Tuple[int, int, float]:
    if not os.path.isdir(ohlcv_dir):
        return 0, 0, 0.0
    cutoff = datetime.now(timezone.utc).date() - timedelta(days=days)
    print(f"\n[2/4] Quét dữ liệu nến OHLCV trong '{ohlcv_dir}' (cũ hơn {days} ngày, trước {cutoff}, giữ tối thiểu {min_bars} nến/TF):")
    bytes_before = _dir_parquet_bytes(ohlcv_dir)
    store = ParquetOHLCVStore(ohlcv_dir)
    trimmed_files, trimmed_bars = store.purge_older_than(
        days=days,
        min_bars=min_bars,
        dry_run=dry_run,
    )
    bytes_after = bytes_before if dry_run else _dir_parquet_bytes(ohlcv_dir)
    saved_mb = max(0.0, (bytes_before - bytes_after) / (1024 * 1024))
    action_tag = "[DRY-RUN SẼ CẮT GỌN]" if dry_run else "[ĐÃ CẮT GỌN]"
    if trimmed_files > 0:
        print(f"  {action_tag} {trimmed_bars} nến cũ trên {trimmed_files} file OHLCV ({saved_mb:.2f} MB).")
    else:
        print(f"  Đã sạch, toàn bộ nến OHLCV nằm trong ngưỡng {days} ngày (hoặc <= {min_bars} nến).")
    return trimmed_files, trimmed_bars, saved_mb


def _resolve_anchored_path(target: str | Path, base_root: Path = ROOT_DIR) -> str:
    p = Path(target)
    if p.is_absolute():
        return str(p.resolve())
    return str((base_root / p).resolve())


def _infer_root_from_target_dir(target_dir: str) -> Path:
    p = Path(target_dir)
    resolved = p.resolve() if p.is_absolute() else (ROOT_DIR / p).resolve()
    if resolved.name in ("reports", "data", "scratch") and (resolved.parent / "data").exists():
        return resolved.parent
    if resolved.parent.name == "scratch" and (resolved.parent.parent / "data").exists():
        return resolved.parent.parent
    return ROOT_DIR


def purge_old_reports(
    reports_dir: str = str(ROOT_DIR / "reports"),
    days: int = 732,
    dry_run: bool = False,
    *,
    retention_days: int | None = None,
    root_dir: Path | str | None = None,
    protected_artifacts: set[Path] | None = None,
) -> Tuple[int, float]:
    eff_days = int(retention_days) if retention_days is not None else int(days)
    if eff_days <= 0:
        return 0, 0.0
    cutoff = datetime.now(timezone.utc).date() - timedelta(days=eff_days)
    removed_count = 0
    reclaimed_bytes = 0

    eff_root = Path(root_dir).resolve() if root_dir is not None else _infer_root_from_target_dir(reports_dir)
    eff_reports_dir = _resolve_anchored_path(reports_dir, eff_root)
    if not os.path.isdir(eff_reports_dir):
        return 0, 0.0

    protected = (
        protected_artifacts
        if protected_artifacts is not None
        else load_protected_journal_artifacts(eff_root)
    )

    print(f"\n[3/4] Quét báo cáo cũ trong '{eff_reports_dir}' (cũ hơn {eff_days} ngày, trước {cutoff}):")
    for fname in sorted(os.listdir(eff_reports_dir)):
        date_str = None
        if fname.startswith("daily_report_") and (fname.endswith(".txt") or fname.endswith(".md")):
            date_str = fname.replace("daily_report_", "").split(".")[0]
        elif fname.startswith("trade_history_") and fname.endswith(".md"):
            date_str = fname.replace("trade_history_", "").split(".")[0]
        elif fname.startswith("tuning_report_") and fname.endswith(".md"):
            date_str = fname.replace("tuning_report_", "").split(".")[0]
        if not date_str:
            continue
        try:
            file_date = datetime.strptime(date_str, "%Y-%m-%d").date()
        except ValueError:
            continue

        if file_date < cutoff:
            file_path = os.path.join(eff_reports_dir, fname)
            if is_path_protected_by_journal(file_path, protected):
                print(f"  🛡️ Bảo toàn file đang được tham chiếu trong research_journal.jsonl: {file_path}")
                continue
            fsize = os.path.getsize(file_path)
            if not dry_run:
                try:
                    os.remove(file_path)
                except Exception as exc:
                    print(f"  ❌ Lỗi khi xóa {file_path}: {exc}")
                    continue
            removed_count += 1
            reclaimed_bytes += fsize

    total_kb = reclaimed_bytes / 1024
    action_tag = "[DRY-RUN SẼ XÓA]" if dry_run else "[ĐÃ XÓA]"
    if removed_count > 0:
        print(f"  {action_tag} {removed_count} file báo cáo ({total_kb:.2f} KB).")
    else:
        print(f"  Đã sạch, không có báo cáo nào cũ hơn {eff_days} ngày.")

    return removed_count, total_kb / 1024


def optimize_sqlite_db(
    db_path: str,
    dry_run: bool = False,
) -> float:
    if not os.path.isfile(db_path):
        return 0.0

    print(f"\n[4/4] Tối ưu hóa SQLite Database '{db_path}':")
    size_before = os.path.getsize(db_path) / (1024 * 1024)
    print(f"  - Dung lượng hiện tại: {size_before:.2f} MB")

    if dry_run:
        print("  - [DRY-RUN] Bỏ qua lệnh VACUUM.")
        return 0.0

    conn: sqlite3.Connection | None = None
    try:
        uri = f"file:{Path(db_path).resolve().as_posix()}?mode=rw"
        conn = sqlite3.connect(uri, uri=True, timeout=3.0)
        cur = conn.cursor()
        cur.execute("VACUUM")
    except Exception as exc:
        print(f"  ❌ Lỗi khi VACUUM database: {exc}")
        return 0.0
    finally:
        if conn is not None:
            conn.close()
    size_after = os.path.getsize(db_path) / (1024 * 1024)
    diff = max(0.0, size_before - size_after)
    print(f"  - Sau khi VACUUM: {size_after:.2f} MB (giảm {diff:.2f} MB).")
    return diff


def purge_stale_vector_mmap(
    mmap_root: str = str(ROOT_DIR / "scratch" / "vector_mmap"),
    max_age_hours: float = 24.0,
    dry_run: bool = False,
    *,
    root_dir: Path | str | None = None,
    protected_artifacts: set[Path] | None = None,
) -> Tuple[int, float]:
    eff_root = Path(root_dir).resolve() if root_dir is not None else _infer_root_from_target_dir(mmap_root)
    eff_mmap_root = _resolve_anchored_path(mmap_root, eff_root)
    if not os.path.isdir(eff_mmap_root):
        return 0, 0.0
    protected = (
        protected_artifacts
        if protected_artifacts is not None
        else load_protected_journal_artifacts(eff_root)
    )
    cutoff_ts = time.time() - max(float(max_age_hours), 0.0) * 3600.0
    protected_mmap_dir: Path | None = None
    env_mmap = os.environ.get("RADAR_VECTOR_MMAP_DIR", "").strip()
    if env_mmap:
        try:
            protected_mmap_dir = Path(env_mmap).resolve()
        except OSError:
            protected_mmap_dir = None
    removed_dirs = 0
    reclaimed_bytes = 0
    for name in sorted(os.listdir(eff_mmap_root)):
        sub = os.path.join(eff_mmap_root, name)
        if not os.path.isdir(sub) or os.path.islink(sub):
            continue
        sub_res = Path(sub).resolve()
        if protected_mmap_dir is not None and (
            sub_res == protected_mmap_dir
            or protected_mmap_dir in sub_res.parents
            or sub_res in protected_mmap_dir.parents
        ):
            continue
        if is_path_protected_by_journal(sub, protected):
            continue
        try:
            mtime = os.path.getmtime(sub)
        except OSError:
            continue
        if mtime >= cutoff_ts:
            continue
        lock_fp = os.path.join(sub, ".active.lock")
        if os.path.exists(lock_fp) and not dry_run:
            try:
                os.remove(lock_fp)
            except OSError:
                continue
        dir_bytes = 0
        for dp, _, fns in os.walk(sub):
            for fn in fns:
                try:
                    dir_bytes += os.path.getsize(os.path.join(dp, fn))
                except OSError:
                    pass
        if not dry_run:
            shutil.rmtree(sub, ignore_errors=True)
            if os.path.exists(sub):
                continue
        removed_dirs += 1
        reclaimed_bytes += dir_bytes
    return removed_dirs, reclaimed_bytes / (1024 * 1024)


def main() -> None:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    settings = get_settings()
    default_days = getattr(settings, "retention_days", 732)

    parser = argparse.ArgumentParser(
        description="Dọn dẹp dữ liệu cũ (Tick Parquet, OHLCV Parquet, Báo cáo, Nén SQLite) theo ngưỡng lưu trữ.",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=default_days,
        help=f"Số ngày giữ lại dữ liệu tick & OHLCV (mặc định: {default_days} ngày từ RETENTION_DAYS).",
    )
    parser.add_argument(
        "--report-days",
        type=int,
        default=default_days,
        help=f"Số ngày giữ lại file báo cáo daily report (mặc định: {default_days} ngày).",
    )
    parser.add_argument(
        "--min-ohlcv-bars",
        type=int,
        default=500,
        help="Số nến tối thiểu luôn giữ lại cho mỗi khung thời gian (mặc định: 500).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Chỉ liệt kê các file sẽ xóa mà không thực hiện xóa thật.",
    )
    parser.add_argument(
        "--clean-ohlcv",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Cắt gọn nến OHLCV cũ hơn ngưỡng lưu trữ (mặc định: BẬT).",
    )
    parser.add_argument(
        "--clean-reports",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Dọn dẹp cả file báo cáo cũ trong thư mục reports/ (mặc định: BẬT).",
    )
    parser.add_argument(
        "--vacuum-db",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Chạy lệnh VACUUM nén file SQLite database (mặc định: BẬT).",
    )

    args = parser.parse_args()
    if int(args.days) <= 0 or int(args.report_days) <= 0:
        print(
            f"[!] --days ({args.days}) và --report-days ({args.report_days}) phải > 0.",
            file=sys.stderr,
        )
        sys.exit(1)
    if int(args.min_ohlcv_bars) < 0:
        print("[!] --min-ohlcv-bars phải >= 0.", file=sys.stderr)
        sys.exit(1)

    print("=" * 65)
    print(f"🧹 CÔNG CỤ DỌN DẸP DỮ LIỆU RADARTRADING {'[DRY-RUN]' if args.dry_run else ''}")
    print(f"  - Ngưỡng lưu trữ Tick & OHLCV: {args.days} ngày")
    print(f"  - Ngưỡng lưu trữ Báo cáo:      {args.report_days} ngày")
    print("=" * 65)

    protected = load_protected_journal_artifacts(ROOT_DIR)
    parquet_dir = _resolve_anchored_path(settings.parquet_dir, ROOT_DIR)
    ohlcv_dir = _resolve_anchored_path(settings.ohlcv_dir, ROOT_DIR)
    reports_dir = str((ROOT_DIR / "reports").resolve())
    paper_db_path = _resolve_anchored_path(settings.paper_db_path, ROOT_DIR)

    tick_files, tick_mb = purge_parquet_ticks(
        parquet_dir=parquet_dir,
        days=args.days,
        dry_run=args.dry_run,
        protected_artifacts=protected,
    )

    ohlcv_files, _, ohlcv_mb = 0, 0, 0.0
    if args.clean_ohlcv:
        ohlcv_files, _, ohlcv_mb = purge_old_ohlcv(
            ohlcv_dir=ohlcv_dir,
            days=args.days,
            min_bars=args.min_ohlcv_bars,
            dry_run=args.dry_run,
        )

    rep_files, rep_mb = 0, 0.0
    if args.clean_reports:
        rep_files, rep_mb = purge_old_reports(
            reports_dir=reports_dir,
            days=args.report_days,
            dry_run=args.dry_run,
            root_dir=ROOT_DIR,
            protected_artifacts=protected,
        )

    db_saved_mb = 0.0
    if args.vacuum_db:
        db_candidates = [paper_db_path]
        data_dir = os.path.dirname(paper_db_path) or str((ROOT_DIR / "data").resolve())
        if os.path.isdir(data_dir):
            for fn in sorted(os.listdir(data_dir)):
                if fn.endswith(".sqlite3") or fn == "boss_paper.db":
                    cand = os.path.join(data_dir, fn)
                    if os.path.abspath(cand) not in {os.path.abspath(p) for p in db_candidates}:
                        db_candidates.append(cand)
        for db_p in db_candidates:
            db_saved_mb += optimize_sqlite_db(
                db_path=db_p,
                dry_run=args.dry_run,
            )

    mmap_dirs, mmap_mb = purge_stale_vector_mmap(
        mmap_root=str((ROOT_DIR / "scratch" / "vector_mmap").resolve()),
        dry_run=args.dry_run,
        root_dir=ROOT_DIR,
        protected_artifacts=protected,
    )
    if mmap_dirs > 0:
        action_tag = "[DRY-RUN SẼ XÓA]" if args.dry_run else "[ĐÃ XÓA]"
        print(f"\n[Vector Mmap] {action_tag} {mmap_dirs} thư mục mmap cũ >24h ({mmap_mb:.2f} MB).")

    print("\n" + "=" * 65)
    total_saved = tick_mb + ohlcv_mb + rep_mb + db_saved_mb + mmap_mb
    verb = "Sẽ giải phóng" if args.dry_run else "Đã giải phóng"
    print(f"✨ KẾT QUẢ: {verb} tổng cộng khoảng {total_saved:.2f} MB ổ cứng ({tick_files + ohlcv_files + rep_files} files).")
    print("=" * 65)


if __name__ == "__main__":
    main()
