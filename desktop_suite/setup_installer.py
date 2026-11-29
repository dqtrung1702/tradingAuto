"""Trình Cài Đặt Giao Diện Windows (Setup Wizard) cho bộ đôi phần mềm độc lập:
  1. RadarTrading Core (`RadarTrading_Core.exe` — Lõi giao dịch 24/7)
  2. RadarQuant Studio (`RadarQuant_Studio.exe` — Bộ não Automation & Kiểm toán độc lập)

Cho phép chọn cài riêng từng phần mềm hoặc cài cả hai, chọn thư mục cài đặt, bảo toàn dữ liệu SQLite/cấu hình `.env` cũ,
và tự động tạo Shortcut ngoài màn hình Desktop + Start Menu của Windows.
"""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tkinter as tk
from tkinter import filedialog, messagebox


from desktop_suite.desktop_common import center_and_front_tk, ensure_stdio_for_windowed_exe


def _payload_source_dir() -> Path:
    if getattr(sys, "frozen", False):
        # Khi chạy từ RadarSuite_Setup.exe, ưu tiên thư mục đi kèm hoặc _MEIPASS/payload
        meipass = getattr(sys, "_MEIPASS", None)
        if meipass and (Path(meipass) / "payload").is_dir():
            return Path(meipass) / "payload"
        exe_dir = Path(sys.executable).resolve().parent
        if (exe_dir / "RadarTrading_Core").is_dir() or (exe_dir / "RadarTrading_Core.exe").is_file():
            return exe_dir
    return Path(__file__).resolve().parent.parent / "dist"


def _ps_quote(val: str) -> str:
    return "'" + str(val).replace("'", "''") + "'"


def _create_windows_shortcut(shortcut_path: Path, target_exe: Path, working_dir: Path, description: str) -> None:
    ps_script = (
        f"$ws = New-Object -ComObject WScript.Shell; "
        f"$s = $ws.CreateShortcut({_ps_quote(str(shortcut_path))}); "
        f"$s.TargetPath = {_ps_quote(str(target_exe))}; "
        f"$s.WorkingDirectory = {_ps_quote(str(working_dir))}; "
        f"$s.Description = {_ps_quote(description)}; "
        f"$s.Save()"
    )
    creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
    subprocess.run(
        ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", ps_script],
        check=False,
        creationflags=creationflags,
    )


def perform_install(
    target_dir: Path,
    install_core: bool,
    install_quant: bool,
    desktop_shortcut: bool,
) -> list[str]:
    src = _payload_source_dir()
    target_dir.mkdir(parents=True, exist_ok=True)
    installed_names: list[str] = []

    desktop_dir = Path(os.path.expandvars(r"%USERPROFILE%\Desktop"))
    start_menu_dir = Path(os.path.expandvars(r"%APPDATA%\Microsoft\Windows\Start Menu\Programs\RadarTrading Suite"))
    start_menu_dir.mkdir(parents=True, exist_ok=True)

    # Khởi tạo thư mục dữ liệu chung giữa 2 App nếu cài cùng máy
    shared_data = target_dir / "data"
    shared_reports = target_dir / "reports"
    shared_data.mkdir(parents=True, exist_ok=True)
    shared_reports.mkdir(parents=True, exist_ok=True)

    # Giữ nguyên .env nếu người dùng đã cài từ trước
    env_dst = target_dir / ".env"
    env_src = src.parent / ".env"
    if not env_dst.exists() and env_src.exists():
        shutil.copy2(env_src, env_dst)

    items = []
    if install_core:
        items.append(("RadarTrading_Core", "RadarTrading Core.lnk", "RadarTrading Core — Lõi Giao dịch SMC 24/7"))
    if install_quant:
        items.append(("RadarQuant_Studio", "RadarQuant Studio.lnk", "RadarQuant Studio — Bộ não Automation & R&D"))

    for base_name, lnk_name, desc in items:
        exe_src = src / f"{base_name}.exe"
        folder_src = src / base_name
        if exe_src.is_file():
            exe_dst = target_dir / f"{base_name}.exe"
            shutil.copy2(exe_src, exe_dst)
            work_dir = target_dir
        elif folder_src.is_dir():
            dst_sub = target_dir / base_name
            shutil.copytree(folder_src, dst_sub, dirs_exist_ok=True)
            exe_dst = dst_sub / f"{base_name}.exe"
            work_dir = target_dir
        else:
            raise FileNotFoundError(f"Không tìm thấy gói biên dịch {base_name} trong {src}")

        _create_windows_shortcut(start_menu_dir / lnk_name, exe_dst, work_dir, desc)
        if desktop_shortcut and desktop_dir.is_dir():
            _create_windows_shortcut(desktop_dir / lnk_name, exe_dst, work_dir, desc)
        installed_names.append(base_name)

    return installed_names


def main() -> int:
    ensure_stdio_for_windowed_exe()
    default_dir = os.path.expandvars(r"%LOCALAPPDATA%\Programs\RadarTradingSuite")

    win = tk.Tk()
    win.title("Trình Cài Đặt RadarTrading Suite v2.0 (Windows 64-bit)")
    win.configure(bg="#0b1120")
    win.resizable(False, False)
    center_and_front_tk(win, 580, 455)

    frame = tk.Frame(win, bg="#0b1120", padx=24, pady=20)
    frame.pack(fill="both", expand=True)

    tk.Label(
        frame,
        text="🚀 CÀI ĐẶT BỘ ĐÔI RADARTRADING SUITE v2.0",
        bg="#0b1120",
        fg="#2bd9a7",
        font=("Segoe UI", 13, "bold"),
    ).pack(anchor="w")
    tk.Label(
        frame,
        text="Kiến trúc Tách Đôi Độc Lập: Lõi Giao Dịch Tốc Độ Cao & Bộ Não Automation Định Lượng",
        bg="#0b1120",
        fg="#94a3b8",
        font=("Segoe UI", 9),
    ).pack(anchor="w", pady=(2, 14))

    var_core = tk.BooleanVar(value=True)
    var_quant = tk.BooleanVar(value=True)
    var_desk = tk.BooleanVar(value=True)
    var_launch = tk.BooleanVar(value=True)
    var_path = tk.StringVar(value=default_dir)

    box = tk.Frame(frame, bg="#131c31", padx=14, pady=12)
    box.pack(fill="x", pady=(0, 14))

    tk.Checkbutton(
        box,
        text="⚡ App 1: RadarTrading Core (Lõi thực thi MT5, 5 mã SMC, Partial TP & Khay hệ thống)",
        variable=var_core,
        bg="#131c31",
        fg="#ffffff",
        selectcolor="#0b1120",
        activebackground="#131c31",
        font=("Segoe UI", 9, "bold"),
    ).pack(anchor="w", pady=3)
    tk.Checkbutton(
        box,
        text="🧠 App 2: RadarQuant Studio (Automation Tin Đỏ 3 phiên, Tinh chỉnh L1+L2 & Kiểm toán 30d)",
        variable=var_quant,
        bg="#131c31",
        fg="#38bdf8",
        selectcolor="#0b1120",
        activebackground="#131c31",
        font=("Segoe UI", 9, "bold"),
    ).pack(anchor="w", pady=3)
    tk.Checkbutton(
        box,
        text="🖥️ Tạo biểu tượng Shortcut ngoài màn hình Desktop",
        variable=var_desk,
        bg="#131c31",
        fg="#cbd5e1",
        selectcolor="#0b1120",
        activebackground="#131c31",
        font=("Segoe UI", 9),
    ).pack(anchor="w", pady=3)
    tk.Checkbutton(
        box,
        text="🚀 Mở ngay RadarTrading Core sau khi cài đặt xong",
        variable=var_launch,
        bg="#131c31",
        fg="#2bd9a7",
        selectcolor="#0b1120",
        activebackground="#131c31",
        font=("Segoe UI", 9, "bold"),
    ).pack(anchor="w", pady=3)

    tk.Label(frame, text="Thư mục cài đặt trên Windows:", bg="#0b1120", fg="#cbd5e1", font=("Segoe UI", 9)).pack(anchor="w")
    path_row = tk.Frame(frame, bg="#0b1120")
    path_row.pack(fill="x", pady=(4, 16))
    ent_path = tk.Entry(path_row, textvariable=var_path, bg="#131c31", fg="#ffffff", relief="flat", font=("Consolas", 9))
    ent_path.pack(side="left", fill="x", expand=True, ipady=5)

    def _browse() -> None:
        chosen = filedialog.askdirectory(initialdir=var_path.get())
        if chosen:
            var_path.set(chosen)

    tk.Button(path_row, text="Chọn...", command=_browse, bg="#1e293b", fg="#ffffff", relief="flat", padx=10).pack(side="left", padx=(6, 0))

    status_lbl = tk.Label(frame, text="Sẵn sàng cài đặt (an toàn 100% cho dữ liệu đang có).", bg="#0b1120", fg="#94a3b8", font=("Segoe UI", 9))
    status_lbl.pack(anchor="w")

    def _do_install() -> None:
        if not var_core.get() and not var_quant.get():
            messagebox.showwarning("Chưa chọn ứng dụng", "Vui lòng chọn cài đặt ít nhất 1 trong 2 ứng dụng.")
            return
        status_lbl.config(text="⏳ Đang giải nén & tạo Shortcut Windows, vui lòng đợi...", fg="#fbbf24")
        win.update_idletasks()
        try:
            target_root = Path(var_path.get().strip())
            installed = perform_install(
                target_root,
                install_core=var_core.get(),
                install_quant=var_quant.get(),
                desktop_shortcut=var_desk.get(),
            )
            status_lbl.config(text="✅ Cài đặt hoàn tất!", fg="#2bd9a7")
            messagebox.showinfo(
                "Cài đặt thành công",
                f"Đã cài đặt thành công:\n• {', '.join(installed)}\n\nThư mục: {target_root}\nShortcut đã sẵn sàng trên Desktop & Start Menu!",
                parent=win,
            )
            if var_launch.get() and "RadarTrading_Core" in installed:
                core_exe = target_root / "RadarTrading_Core" / "RadarTrading_Core.exe"
                if not core_exe.is_file():
                    core_exe = target_root / "RadarTrading_Core.exe"
                if core_exe.is_file():
                    subprocess.Popen([str(core_exe)], cwd=str(target_root))
            win.destroy()
        except Exception as exc:
            status_lbl.config(text=f"❌ Lỗi cài đặt: {exc}", fg="#f87171")
            messagebox.showerror("Lỗi cài đặt", str(exc))

    btn_row = tk.Frame(frame, bg="#0b1120")
    btn_row.pack(fill="x", side="bottom")
    tk.Button(
        btn_row,
        text="⚡ Cài Đặt Ngay",
        command=_do_install,
        bg="#2bd9a7",
        fg="#052018",
        font=("Segoe UI", 10, "bold"),
        relief="flat",
        padx=20,
        pady=7,
    ).pack(side="right")
    tk.Button(
        btn_row,
        text="Hủy",
        command=win.destroy,
        bg="#1e293b",
        fg="#e2e8f0",
        font=("Segoe UI", 10),
        relief="flat",
        padx=14,
        pady=7,
    ).pack(side="right", padx=(0, 8))

    win.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
