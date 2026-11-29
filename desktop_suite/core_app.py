"""App 1 Độc Lập: RadarTrading Core Desktop — Lõi Giao dịch Tự động 24/7 trên Windows.

Tính năng nổi bật:
  - Cơ chế Single-Instance / Smart Attach: Nếu phát hiện server cổng 8000 đang chạy sẵn trên máy, tự động gắn kết
    và mở cửa sổ giao diện điều khiển ngay mà KHÔNG khởi tạo trùng kết nối MT5.
  - Nếu chưa có tiến trình nào chạy: Tự động khởi chạy ngầm FastAPI + Uvicorn + 5 SMC Hybrid Engines bên trong `.exe`.
  - Đi kèm Khay hệ thống Windows (System Tray) + Hộp thoại Cài đặt Hệ thống (`.env` GUI: MT5, Telegram, Chế độ Paper/Live, Bridge Key).
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys
import threading
import time
import tkinter as tk
from tkinter import messagebox, ttk

import uvicorn

from desktop_suite.desktop_common import (  # noqa: E402
    center_and_front_tk,
    create_tray_icon_image,
    ensure_stdio_for_windowed_exe,
    is_port_open,
    open_native_app_window,
    read_env_file,
    resolve_app_root,
    resolve_bundle_root,
    update_env_file,
)

APP_ROOT = resolve_app_root()
ensure_stdio_for_windowed_exe(APP_ROOT / "logs" / "core_desktop.log")
BUNDLE_ROOT = resolve_bundle_root()
for _p in (APP_ROOT, BUNDLE_ROOT):
    if str(_p) not in sys.path and _p.exists():
        sys.path.insert(0, str(_p))


def open_settings_dialog(root_dir: Path, parent: tk.Misc | None = None) -> None:
    """Cửa sổ cài đặt trực quan trên Windows cho phép cấu hình MT5, Telegram, Chế độ Live/Paper & Bridge Key."""
    env_path = root_dir / ".env"
    cur = read_env_file(env_path)

    win = tk.Toplevel(parent) if parent is not None else tk.Tk()
    win.title("⚙️ Cài đặt RadarTrading Core (MT5 • Telegram • Bridge)")
    win.configure(bg="#0b1120")
    win.resizable(True, True)
    center_and_front_tk(win, 560, 520)
    if parent is not None:
        win.transient(parent)
        win.grab_set()

    fields = [
        ("TRADING_MODE", "Chế độ giao dịch (paper / live):", cur.get("TRADING_MODE", "live"), False),
        ("MT5_LOGIN", "Số tài khoản MT5 (để trống nếu lấy theo MT5 đang mở):", cur.get("MT5_LOGIN", ""), False),
        ("MT5_PASSWORD", "Mật khẩu MT5:", cur.get("MT5_PASSWORD", ""), True),
        ("MT5_SERVER", "Máy chủ sàn (ví dụ Exness-MT5Real):", cur.get("MT5_SERVER", ""), False),
        ("MT5_TERMINAL_PATH", "Đường dẫn terminal64.exe (tùy chọn):", cur.get("MT5_TERMINAL_PATH", ""), False),
        ("TELEGRAM_BOT_TOKEN", "Telegram Bot Token:", cur.get("TELEGRAM_BOT_TOKEN", ""), False),
        ("TELEGRAM_CHAT_ID", "Telegram Chat ID:", cur.get("TELEGRAM_CHAT_ID", ""), False),
        ("BRIDGE_API_KEY", "Khóa bảo mật Bridge (nếu nối App 2 từ máy khác):", cur.get("BRIDGE_API_KEY", ""), True),
    ]

    entries: dict[str, tk.Entry] = {}
    container = tk.Frame(win, bg="#0b1120", padx=20, pady=15)
    container.pack(fill="both", expand=True)

    tk.Label(
        container,
        text="CẤU HÌNH LÕI GIAO DỊCH RADARTRADING CORE",
        bg="#0b1120",
        fg="#2bd9a7",
        font=("Segoe UI", 12, "bold"),
    ).pack(anchor="w", pady=(0, 10))

    for key, label_txt, val, secret in fields:
        tk.Label(container, text=label_txt, bg="#0b1120", fg="#cbd5e1", font=("Segoe UI", 9)).pack(anchor="w")
        ent = tk.Entry(
            container,
            bg="#131c31",
            fg="#ffffff",
            insertbackground="#ffffff",
            relief="flat",
            show="*" if secret else "",
            font=("Consolas", 10),
        )
        ent.insert(0, val)
        ent.pack(fill="x", pady=(2, 7), ipady=4)
        entries[key] = ent

    def _save() -> None:
        updates = {k: e.get().strip() for k, e in entries.items() if e.get().strip() or k in cur}
        update_env_file(env_path, updates)
        messagebox.showinfo(
            "Đã lưu thành công",
            f"Đã lưu cấu hình vào:\n{env_path}\n\nKhởi động lại RadarTrading Core để áp dụng thông số kết nối mới.",
        )
        win.destroy()

    btn_frame = tk.Frame(container, bg="#0b1120")
    btn_frame.pack(fill="x", pady=(10, 0))
    tk.Button(
        btn_frame,
        text="💾 Lưu Cấu Hình (.env)",
        command=_save,
        bg="#2bd9a7",
        fg="#052018",
        font=("Segoe UI", 10, "bold"),
        relief="flat",
        padx=16,
        pady=6,
    ).pack(side="right")
    tk.Button(
        btn_frame,
        text="Đóng",
        command=win.destroy,
        bg="#1e293b",
        fg="#e2e8f0",
        font=("Segoe UI", 10),
        relief="flat",
        padx=14,
        pady=6,
    ).pack(side="right", padx=(0, 8))

    if parent is None:
        win.mainloop()


def run_core_desktop(host: str = "127.0.0.1", port: int = 8000, open_settings_only: bool = False, headless: bool = False) -> int:
    os.chdir(APP_ROOT)
    if open_settings_only:
        open_settings_dialog(APP_ROOT)
        return 0

    url = f"http://127.0.0.1:{port}"
    already_running = is_port_open("127.0.0.1", port)
    server: uvicorn.Server | None = None
    srv_thread: threading.Thread | None = None

    if not already_running:
        from app.main import app as fastapi_app

        uv_cfg = uvicorn.Config(fastapi_app, host=host, port=port, log_level="info", log_config=None)
        server = uvicorn.Server(uv_cfg)
        srv_thread = threading.Thread(target=server.run, daemon=True, name="radar-core-server")
        srv_thread.start()

    if headless:
        while srv_thread is not None and srv_thread.is_alive():
            time.sleep(1.0)
        return 0

    # Mở ngay Bảng Điều Khiển Windows Native trên thanh Taskbar (0.2 giây) để người dùng thấy phản hồi tức thì!
    hub = tk.Tk()
    hub.title("⚡ RadarTrading Core — Lõi Giao Dịch Tự Động 24/7")
    hub.configure(bg="#0b1120")
    hub.resizable(False, False)
    center_and_front_tk(hub, 540, 350)

    tray_ref: list = []

    wrap = tk.Frame(hub, bg="#0b1120", padx=24, pady=20)
    wrap.pack(fill="both", expand=True)

    tk.Label(
        wrap,
        text="⚡ RADARTRADING CORE (LÕI GIAO DỊCH 5 MÃ SMC)",
        bg="#0b1120",
        fg="#2bd9a7",
        font=("Segoe UI", 12, "bold"),
    ).pack(anchor="w")

    tk.Label(
        wrap,
        text=f"Thư mục dữ liệu: {APP_ROOT}",
        bg="#0b1120",
        fg="#94a3b8",
        font=("Consolas", 8),
    ).pack(anchor="w", pady=(2, 12))

    status_box = tk.Frame(wrap, bg="#131c31", padx=14, pady=12)
    status_box.pack(fill="x", pady=(0, 14))
    status_lbl = tk.Label(
        status_box,
        text=(
            f"🔗 Đã gắn kết tiến trình Core đang chạy tại {url}"
            if already_running
            else "⏳ Đang khởi động máy chủ FastAPI & kết nối MT5 (khoảng 2 giây)..."
        ),
        bg="#131c31",
        fg="#38bdf8" if already_running else "#fbbf24",
        font=("Segoe UI", 9, "bold"),
    )
    status_lbl.pack(anchor="w")

    def _open_app_ui() -> None:
        open_native_app_window(url, profile_tag="RadarTradingCore")

    def _open_default_browser() -> None:
        try:
            if hasattr(os, "startfile"):
                os.startfile(url)  # type: ignore[attr-defined]
                return
        except Exception:
            pass
        import webbrowser

        webbrowser.open(url)

    def _hide_to_tray() -> None:
        if tray_ref:
            hub.withdraw()
        else:
            hub.iconify()

    def _full_quit() -> None:
        if already_running and server is None:
            hub.destroy()
            return
        if messagebox.askyesno("Xác nhận dừng Bot", "Bạn có chắc muốn dừng Lõi Giao Dịch RadarTrading Core?", parent=hub):
            if server is not None:
                server.should_exit = True
            if tray_ref:
                try:
                    tray_ref[0].stop()
                except Exception:
                    pass
            hub.destroy()

    hub.protocol("WM_DELETE_WINDOW", _hide_to_tray if not already_running else hub.destroy)

    btn_main = tk.Button(
        wrap,
        text="🖥️ Mở Màn Hình Giao Dịch & Bản Đồ Plan (App Window)",
        command=_open_app_ui,
        bg="#2bd9a7",
        fg="#052018",
        font=("Segoe UI", 10, "bold"),
        relief="flat",
        pady=9,
    )
    btn_main.pack(fill="x", pady=(0, 8))

    row2 = tk.Frame(wrap, bg="#0b1120")
    row2.pack(fill="x", pady=(0, 10))
    tk.Button(
        row2,
        text="🌐 Mở trên Trình duyệt mặc định",
        command=_open_default_browser,
        bg="#1e293b",
        fg="#e2e8f0",
        font=("Segoe UI", 9),
        relief="flat",
        pady=6,
    ).pack(side="left", fill="x", expand=True, padx=(0, 5))
    tk.Button(
        row2,
        text="⚙️ Cài đặt MT5 • Telegram (.env)",
        command=lambda: open_settings_dialog(APP_ROOT, parent=hub),
        bg="#1e293b",
        fg="#38bdf8",
        font=("Segoe UI", 9, "bold"),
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
        text="❌ Đóng cửa sổ" if already_running else "❌ Dừng Bot & Thoát",
        command=_full_quit,
        bg="#3f1d2e",
        fg="#fca5a5",
        font=("Segoe UI", 9, "bold"),
        relief="flat",
        padx=12,
        pady=5,
    ).pack(side="right")

    # Khởi tạo biểu tượng Khay hệ thống (System Tray) chạy song song trên thread riêng
    if not already_running:
        def _start_tray() -> None:
            try:
                import pystray

                img = create_tray_icon_image(accent_rgb=(43, 217, 167))
                if img is None:
                    return
                menu = pystray.Menu(
                    pystray.MenuItem("⚡ Hiện Bảng Điều Khiển", lambda icon, item: hub.after(0, lambda: center_and_front_tk(hub, 540, 350)), default=True),
                    pystray.MenuItem("🖥️ Mở Giao Diện Giao Dịch & Plan", lambda icon, item: hub.after(0, _open_app_ui)),
                    pystray.MenuItem("⚙️ Cài đặt MT5 • Telegram", lambda icon, item: hub.after(0, lambda: open_settings_dialog(APP_ROOT, parent=hub))),
                    pystray.Menu.SEPARATOR,
                    pystray.MenuItem("❌ Dừng Bot & Thoát", lambda icon, item: hub.after(0, _full_quit)),
                )
                tray = pystray.Icon("RadarTradingCore", img, "RadarTrading Core (24/7 SMC Engine)", menu)
                tray_ref.append(tray)
                tray.run()
            except Exception:
                pass

        threading.Thread(target=_start_tray, daemon=True, name="radar-core-tray").start()

    # Tự động kiểm tra cổng sẵn sàng rồi bung giao diện Web App chính ngay lập tức
    def _poll_ready(attempt: int = 0) -> None:
        if is_port_open("127.0.0.1", port):
            status_lbl.config(
                text=f"🟢 Đang hoạt động tại {url} (5 Engine SMC sẵn sàng)",
                fg="#2bd9a7",
            )
            _open_app_ui()
            return
        if attempt < 60:
            hub.after(300, lambda: _poll_ready(attempt + 1))
        else:
            status_lbl.config(text=f"⚠️ Máy chủ đang khởi động chậm — bấm nút bên dưới để mở {url}", fg="#f87171")

    hub.after(250, _poll_ready)
    hub.mainloop()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="RadarTrading Core - Windows Desktop Execution App")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--settings", action="store_true", help="Open .env settings dialog only")
    parser.add_argument("--headless", action="store_true", help="Run server without GUI")
    args = parser.parse_args()
    return run_core_desktop(host=args.host, port=args.port, open_settings_only=args.settings, headless=args.headless)


if __name__ == "__main__":
    raise SystemExit(main())
