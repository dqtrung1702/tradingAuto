#!/usr/bin/env python3
"""Script chạy thủ công hoặc lập lịch cron tổng hợp báo cáo giao dịch cuối ngày."""

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

# Thêm thư mục gốc vào PYTHONPATH
BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))

from app.config import get_settings
from app.daily_reporter import (
    collect_daily_report_data,
    dispatch_daily_report,
    format_daily_telegram_report,
)
from app.paper_store import PaperStore

HCM = ZoneInfo("Asia/Ho_Chi_Minh")


def main() -> int:
    parser = argparse.ArgumentParser(description="Tổng hợp báo cáo giao dịch cuối ngày RadarTrading.")
    parser.add_argument("--date", type=str, default=None, help="Ngày cần tổng hợp (YYYY-MM-DD), mặc định là ngày hôm nay.")
    parser.add_argument("--send-telegram", action="store_true", default=False, help="Gửi bản tóm tắt số liệu qua Telegram (mặc định tắt, chỉ lưu file).")
    args = parser.parse_args()

    target_date = None
    if args.date:
        target_date = datetime.strptime(args.date, "%Y-%m-%d").date()
    else:
        target_date = datetime.now(timezone.utc).astimezone(HCM).date()

    settings = get_settings()
    store = PaperStore(Path(settings.paper_db_path))
    store.initialize()

    print(f"[*] Bắt đầu tổng hợp báo cáo ngày: {target_date.isoformat()}...")
    try:
        summary_msg, saved_path = dispatch_daily_report(
            settings=settings,
            store=store,
            target_date=target_date,
            send_telegram=args.send_telegram,
        )
        print("\n" + "=" * 60)
        print("TÓM TẮT SỐ LIỆU GIAO DỊCH:")
        print(summary_msg)
        print("=" * 60)
        print(f"\n[✓] ĐÃ LƯU BÁO CÁO SỐ LIỆU VÀO:")
        print(f"    👉 {saved_path}")
        if args.send_telegram:
            print("[✓] Đã gửi bản tóm tắt số liệu qua Telegram.")
        else:
            print("[i] Không gửi Telegram (theo yêu cầu chỉ lưu file).")
    except Exception as exc:
        print(f"[!] Lỗi khi tạo/lưu báo cáo: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
