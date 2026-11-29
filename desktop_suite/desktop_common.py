"""Tiện ích nền tảng dùng chung cho bộ ứng dụng Windows Desktop (RadarTrading Core & RadarQuant Studio)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import webbrowser
from typing import Any


def ensure_stdio_for_windowed_exe(log_path: Path | None = None) -> None:
    """Khi đóng gói PyInstaller trên Windows:
    1. Nếu `--noconsole`, `sys.stdout`/`sys.stderr` là `None` -> gắn vào file log UTF-8.
    2. Nếu có console/pipe mặc định `cp1252`, ép sang `utf-8` (`errors='replace'`) để không bao giờ văng `UnicodeEncodeError` khi in tiếng Việt/emoji."""
    os.environ.setdefault("PYTHONUTF8", "1")
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")

    for stream_name in ("stdout", "stderr"):
        stream = getattr(sys, stream_name, None)
        if stream is not None and hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass

    if sys.stdout is not None and sys.stderr is not None:
        return
    target = None
    if log_path is not None:
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            target = open(log_path, "a", encoding="utf-8", errors="replace", buffering=1)  # noqa: SIM115
        except Exception:
            target = None
    if target is None:
        target = open(os.devnull, "w", encoding="utf-8", errors="replace")  # noqa: SIM115
    if sys.stdout is None:
        sys.stdout = target
    if sys.stderr is None:
        sys.stderr = target


def resolve_app_root() -> Path:
    """Xác định thư mục gốc dữ liệu làm việc (hỗ trợ cả chạy từ Python lẫn chạy từ file đóng gói .exe)."""
    env_override = os.getenv("RADAR_WORKSPACE_DIR", "").strip()
    if env_override:
        p = Path(env_override)
        if p.exists():
            return p.resolve()
    if getattr(sys, "frozen", False):
        exe_dir = Path(sys.executable).resolve().parent
        # Kiểm tra exe_dir trước, sau đó đến thư mục cha (khi cài trong <InstallDir>\RadarTrading_Core\RadarTrading_Core.exe)
        for cand in (exe_dir, exe_dir.parent, exe_dir.parent.parent):
            if (cand / ".env").is_file() or (cand / "data").is_dir():
                return cand
        return exe_dir
    return Path(__file__).resolve().parent.parent


def resolve_bundle_root() -> Path:
    """Xác định thư mục chứa code/scripts đóng gói nội bộ (_MEIPASS khi chạy .exe)."""
    meipass = getattr(sys, "_MEIPASS", None)
    if meipass:
        return Path(meipass)
    return Path(__file__).resolve().parent.parent


def is_port_open(host: str, port: int, timeout: float = 0.6) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def find_free_port(preferred: int = 8090, host: str = "127.0.0.1") -> int:
    if not is_port_open(host, preferred, timeout=0.25):
        return preferred
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((host, 0))
        return int(s.getsockname()[1])


def find_app_browser_exe() -> str | None:
    """Tìm trình duyệt nhân Chromium có sẵn trên Windows (Edge / Chrome) để mở cửa sổ App độc lập không thanh địa chỉ."""
    candidates = [
        os.path.expandvars(r"%ProgramFiles(x86)%\Microsoft\Edge\Application\msedge.exe"),
        os.path.expandvars(r"%ProgramFiles%\Microsoft\Edge\Application\msedge.exe"),
        os.path.expandvars(r"%ProgramFiles%\Google\Chrome\Application\chrome.exe"),
        os.path.expandvars(r"%ProgramFiles(x86)%\Google\Chrome\Application\chrome.exe"),
        os.path.expandvars(r"%LocalAppData%\Google\Chrome\Application\chrome.exe"),
    ]
    for path in candidates:
        if path and os.path.isfile(path):
            return path
    for cmd in ("msedge", "chrome"):
        found = shutil.which(cmd)
        if found:
            return found
    return None


def open_native_app_window(url: str, profile_tag: str = "RadarDesktop") -> None:
    """Mở giao diện dưới dạng cửa sổ phần mềm Windows độc lập (App Mode — không tab, không thanh URL).
    Sử dụng `--user-data-dir` riêng biệt và KHÔNG gắn `CREATE_NO_WINDOW` để tránh bị Edge Startup Boost nuốt cửa sổ ngầm trên Windows 11."""
    browser_exe = find_app_browser_exe()
    if browser_exe:
        try:
            safe_tag = "".join(c if c.isalnum() or c in ("-", "_") else "_" for c in profile_tag)
            profile_dir = Path(os.path.expandvars(rf"%LOCALAPPDATA%\RadarTradingSuite\webview_{safe_tag}"))
            profile_dir.mkdir(parents=True, exist_ok=True)
            subprocess.Popen(
                [
                    browser_exe,
                    f"--user-data-dir={profile_dir}",
                    f"--app={url}",
                    "--new-window",
                    "--window-size=1440,900",
                    "--no-first-run",
                    "--no-default-browser-check",
                ]
            )
            return
        except Exception:
            pass
    try:
        if hasattr(os, "startfile"):
            os.startfile(url)  # type: ignore[attr-defined]
            return
    except Exception:
        pass
    webbrowser.open(url)


def center_and_front_tk(win: Any, width: int, height: int) -> None:
    """Căn giữa màn hình Windows và đưa cửa sổ Tkinter nổi lên trên cùng ngay khi click file .exe."""
    try:
        sw = win.winfo_screenwidth()
        sh = win.winfo_screenheight()
        x = max(20, int((sw - width) / 2))
        y = max(20, int((sh - height) / 2) - 20)
        win.geometry(f"{width}x{height}+{x}+{y}")
        win.deiconify()
        win.lift()
        win.attributes("-topmost", True)
        win.focus_force()
        win.after(450, lambda: win.attributes("-topmost", False))
    except Exception:
        win.geometry(f"{width}x{height}")


def read_env_file(env_path: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    if not env_path.exists():
        return result
    for raw in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        val = v.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        result[k.strip()] = val
    return result


def update_env_file(env_path: Path, updates: dict[str, str]) -> None:
    """Cập nhật an toàn các biến trong file `.env`, giữ nguyên toàn bộ comment và các dòng cấu hình khác."""
    lines: list[str] = []
    if env_path.exists():
        lines = env_path.read_text(encoding="utf-8", errors="ignore").splitlines()

    remaining = {k.strip(): str(v) for k, v in updates.items() if k.strip()}
    new_lines: list[str] = []
    for raw in lines:
        stripped = raw.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            k = stripped.split("=", 1)[0].strip()
            if k in remaining:
                val = remaining.pop(k)
                new_lines.append(f"{k}={val}")
                continue
        new_lines.append(raw)

    if remaining:
        if new_lines and new_lines[-1].strip():
            new_lines.append("")
        for k, val in remaining.items():
            new_lines.append(f"{k}={val}")

    env_path.parent.mkdir(parents=True, exist_ok=True)
    env_path.write_text("\n".join(new_lines) + "\n", encoding="utf-8")


def create_tray_icon_image(accent_rgb: tuple[int, int, int] = (43, 217, 167)):
    """Tạo icon sắc nét trên RAM bằng Pillow (không cần kèm file ảnh rời dễ thất lạc khi đóng gói)."""
    try:
        from PIL import Image, ImageDraw

        img = Image.new("RGBA", (64, 64), (0, 0, 0, 0))
        draw = ImageDraw.Draw(img)
        draw.rounded_rectangle((4, 4, 60, 60), radius=14, fill=(18, 27, 46, 255), outline=accent_rgb, width=3)
        draw.ellipse((16, 16, 48, 48), outline=accent_rgb, width=3)
        draw.ellipse((27, 27, 37, 37), fill=accent_rgb)
        draw.line((32, 32, 48, 18), fill=(255, 255, 255, 255), width=3)
        return img
    except Exception:
        return None


def load_json_config(path: Path, default: dict[str, Any]) -> dict[str, Any]:
    if not path.exists():
        return dict(default)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            merged = dict(default)
            merged.update(data)
            return merged
    except Exception:
        pass
    return dict(default)


def save_json_config(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
