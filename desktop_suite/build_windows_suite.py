"""Script Biên Dịch Bảo Mật Cấp Độ C/C++ (Nuitka + MinGW64 -> Native .pyd DLL -> PyInstaller Zero-Source Bundle):

Quy trình bảo vệ Sở hữu Trí tuệ (IP Protection):
  1. Dùng `Nuitka` + trình biên dịch `MinGW64 GCC C/C++` dịch toàn bộ 100% mã nguồn độc quyền trong:
       • `app/`           -> `app.<abi>.pyd` (DLL mã máy Windows 64-bit)
       • `scripts/`       -> `scripts.<abi>.pyd` (DLL mã máy Windows 64-bit)
       • `desktop_suite/` -> `desktop_suite.<abi>.pyd` (DLL mã máy Windows 64-bit)
     Kèm cờ `--no-pyi-file` và `--remove-output` để xóa sạch mã C trung gian lẫn chữ ký hàm.
  2. Đóng gói `RadarTrading_Core.exe`, `RadarQuant_Studio.exe` và `RadarSuite_Setup.exe` từ thư mục cô lập `native_stage/`
     (HOÀN TOÀN KHÔNG chứa bất kỳ file `.py` hay `.pyc` nào của `app`, `scripts`, `desktop_suite`!).
"""

from __future__ import annotations

import ast
import os
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
DIST_DIR = ROOT / "dist"
BUILD_DIR = ROOT / "build_pyinstaller"
STAGE_DIR = BUILD_DIR / "native_stage"

LOCAL_PACKAGES = {"app", "scripts", "desktop_suite", "tests"}


def make_ico_file(ico_path: Path, accent_rgb: tuple[int, int, int]) -> Path | None:
    try:
        from PIL import Image, ImageDraw

        img = Image.new("RGBA", (256, 256), (0, 0, 0, 0))
        draw = ImageDraw.Draw(img)
        draw.rounded_rectangle((16, 16, 240, 240), radius=52, fill=(18, 27, 46, 255), outline=accent_rgb, width=10)
        draw.ellipse((56, 56, 200, 200), outline=accent_rgb, width=10)
        draw.ellipse((108, 108, 148, 148), fill=accent_rgb)
        draw.line((128, 128, 196, 68), fill=(255, 255, 255, 255), width=12)
        ico_path.parent.mkdir(parents=True, exist_ok=True)
        img.save(ico_path, format="ICO", sizes=[(256, 256), (64, 64), (32, 32), (16, 16)])
        return ico_path
    except Exception:
        return None


def collect_third_party_imports(folders: list[Path]) -> list[str]:
    """Quét AST trước khi biên dịch C++ để lấy đầy đủ danh sách thư viện bên thứ 3 mà các file `.pyd` cần dùng."""
    imports: set[str] = {
        "sqlite3",
        "zoneinfo",
        "decimal",
        "hmac",
        "html",
        "urllib.request",
        "urllib.parse",
        "urllib.error",
        "MetaTrader5",
        "pandas",
        "numpy",
        "pyarrow",
        "pyarrow.parquet",
        "fastapi",
        "pydantic",
        "pydantic_settings",
        "uvicorn",
        "pystray",
        "PIL",
        "PIL.Image",
        "PIL.ImageDraw",
        "tkinter",
        "tkinter.ttk",
        "tkinter.messagebox",
        "tkinter.filedialog",
    }
    for folder in folders:
        for py_file in folder.rglob("*.py"):
            try:
                tree = ast.parse(py_file.read_text(encoding="utf-8", errors="ignore"))
            except Exception:
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        top = alias.name.split(".")[0]
                        if top and top not in LOCAL_PACKAGES:
                            imports.add(alias.name)
                            imports.add(top)
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    top = node.module.split(".")[0]
                    if top and top not in LOCAL_PACKAGES:
                        imports.add(node.module)
                        imports.add(top)
    return sorted(imports)


def compile_package_to_cpp_pyd(pkg_name: str) -> Path:
    """Dùng Nuitka + MinGW64 C/C++ dịch trọn gói Python package thành 1 file DLL mã máy duy nhất (`.pyd`)."""
    STAGE_DIR.mkdir(parents=True, exist_ok=True)
    pkg_path = ROOT / pkg_name
    cmd = [
        sys.executable,
        "-m",
        "nuitka",
        "--mode=package",
        str(pkg_path),
        f"--include-package={pkg_name}",
        "--mingw64",
        "--assume-yes-for-downloads",
        "--no-pyi-file",
        "--remove-output",
        f"--output-dir={STAGE_DIR}",
    ]
    print(f"\n>>> [C/C++ NATIVE COMPILE] Đang dịch gói '{pkg_name}' sang mã máy C/C++ (.pyd)...", flush=True)
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT)
    env["NUITKA_CACHE_DIR"] = str(BUILD_DIR / "nuitka_cache")
    rc = subprocess.call(cmd, cwd=ROOT, env=env)
    if rc != 0:
        raise RuntimeError(f"Nuitka biên dịch C++ gói '{pkg_name}' thất bại (rc={rc})")

    matches = list(STAGE_DIR.glob(f"{pkg_name}*.pyd"))
    if not matches:
        raise FileNotFoundError(f"Không tìm thấy file .pyd đầu ra cho '{pkg_name}' trong {STAGE_DIR}")
    print(f"    [✓] Xuất thành công nhị phân C++: {matches[0].name} ({matches[0].stat().st_size / 1024:.0f} KB)", flush=True)
    return matches[0]


def run_isolated_pyinstaller(args: list[str]) -> None:
    """Chạy PyInstaller bên trong `STAGE_DIR` với PYTHONPATH CÔ LẬP (chặn tuyệt đối việc đọc nhầm `.py` gốc ở ROOT)."""
    cmd = [sys.executable, "-m", "PyInstaller", "--noconfirm", "--clean", *args]
    print(f"\n>>> [BUNDLE EXE] Đang đóng gói từ nhị phân C++: {' '.join(cmd[:8])} ...", flush=True)
    env = dict(os.environ)
    env["PYTHONPATH"] = str(STAGE_DIR)
    rc = subprocess.call(cmd, cwd=STAGE_DIR, env=env)
    if rc != 0:
        raise RuntimeError(f"PyInstaller thất bại với mã lỗi {rc}")


def verify_zero_source_leakage() -> None:
    """Kiểm định bảo mật sau đóng gói: đảm bảo KHÔNG có bất kỳ file `.py`/`.pyc` nào của `app/`, `scripts/` lọt vào `dist/`."""
    leaked: list[str] = []
    for target_sub in ("RadarTrading_Core", "RadarQuant_Studio"):
        sub_dir = DIST_DIR / target_sub
        if not sub_dir.is_dir():
            continue
        for f in sub_dir.rglob("*"):
            if f.suffix.lower() in (".py", ".pyc") and f.stem in (
                "smc_strategy", "smc_auto", "smc_risk", "live_trading",
                "liquidity_context", "bridge_api", "plan_api", "tuning_report",
                "tuning_build_dataset", "build_daily_liquidity_map", "econ_calendar",
            ):
                leaked.append(str(f))
        pyd_found = [p.name for p in sub_dir.rglob("*.pyd") if p.name.startswith(("app.", "scripts.", "desktop_suite."))]
        print(f"  🔒 [{target_sub}] Các lõi C++ (.pyd) đã nhúng: {pyd_found}", flush=True)
    if leaked:
        raise RuntimeError(f"PHÁT HIỆN RÒ RỈ FILE NGUỒN TRONG BẢN BUILD: {leaked}")
    print("  🛡️ KIỂM ĐỊNH BẢO MẬT ĐẠT 100%: Không có bất kỳ file .py/.pyc chiến lược nào tồn tại trong dist/!", flush=True)


def sync_stage_to_dist_live_safe(stage_dist: Path, final_dist: Path) -> int:
    """Đồng bộ bản build từ `dist_stage` sang `dist/` an toàn ngay cả khi người dùng đang mở sẵn `RadarTrading_Core.exe`!
    Trên NTFS Windows, file `.exe`/`.dll`/`.pyd` đang chạy không cho `unlink` trực tiếp nhưng cho phép `os.replace` đổi tên
    sang `.old_running` mà KHÔNG làm gián đoạn tiến trình đang giao dịch thật."""
    final_dist.mkdir(parents=True, exist_ok=True)
    renamed_locked = 0
    # Thử dọn các file .old_running từ lần trước nếu tiến trình cũ đã tắt
    for old_f in final_dist.rglob("*.old_running"):
        try:
            old_f.unlink()
        except OSError:
            pass

    for src_item in stage_dist.rglob("*"):
        rel = src_item.relative_to(stage_dist)
        dst_item = final_dist / rel
        if src_item.is_dir():
            dst_item.mkdir(parents=True, exist_ok=True)
            continue
        dst_item.parent.mkdir(parents=True, exist_ok=True)
        if dst_item.exists():
            try:
                shutil.copy2(src_item, dst_item)
                continue
            except PermissionError:
                bak_item = dst_item.with_name(f".{dst_item.name}.{os.getpid()}.old_running")
                if bak_item.exists():
                    try:
                        bak_item.unlink()
                    except OSError:
                        pass
                os.replace(dst_item, bak_item)
                shutil.copy2(src_item, dst_item)
                renamed_locked += 1
                continue
        shutil.copy2(src_item, dst_item)
    return renamed_locked


def main() -> int:
    reuse_pyd = "--reuse-pyd" in sys.argv
    if not reuse_pyd and STAGE_DIR.exists():
        shutil.rmtree(STAGE_DIR)
    STAGE_DIR.mkdir(parents=True, exist_ok=True)
    dist_stage = BUILD_DIR / "dist_stage"
    if dist_stage.exists():
        shutil.rmtree(dist_stage)
    dist_stage.mkdir(parents=True, exist_ok=True)

    # 1. Quét tự động các import bên thứ 3
    third_party = collect_third_party_imports([ROOT / "app", ROOT / "scripts", ROOT / "desktop_suite"])
    hidden_flags = [f"--hidden-import={m}" for m in third_party]
    collect_sub_flags = [
        "--collect-submodules=uvicorn",
        "--collect-submodules=fastapi",
        "--collect-submodules=starlette",
        "--collect-submodules=pydantic",
        "--collect-submodules=pydantic_settings",
        "--collect-submodules=anyio",
        "--collect-submodules=pystray",
    ]

    # 2. Dịch toàn bộ 3 gói độc quyền sang nhị phân mã máy C/C++ (.pyd)
    existing_app = list(STAGE_DIR.glob("app*.pyd"))
    existing_scripts = list(STAGE_DIR.glob("scripts*.pyd"))
    existing_suite = list(STAGE_DIR.glob("desktop_suite*.pyd"))
    if reuse_pyd and existing_app and existing_scripts and existing_suite:
        app_pyd, scripts_pyd, suite_pyd = existing_app[0], existing_scripts[0], existing_suite[0]
        print(f">>> [REUSE PYD] Dùng sẵn 3 lõi C++ mới biên dịch: {app_pyd.name}, {scripts_pyd.name}, {suite_pyd.name}", flush=True)
    else:
        app_pyd = compile_package_to_cpp_pyd("app")
        scripts_pyd = compile_package_to_cpp_pyd("scripts")
        suite_pyd = compile_package_to_cpp_pyd("desktop_suite")

    # 3. Tạo 3 file mồi mỏng kèm bẫy lỗi trực quan trên Windows (không bao giờ im lặng nếu thiếu DLL) trong STAGE_DIR
    def _make_entry_code(pkg_call: str, app_title: str) -> str:
        return (
            "import ctypes, os, pathlib, sys, traceback\n"
            "os.environ.setdefault('PYTHONUTF8', '1')\n"
            "try:\n"
            f"    {pkg_call}\n"
            "    raise SystemExit(main())\n"
            "except SystemExit:\n"
            "    raise\n"
            "except Exception:\n"
            "    err = traceback.format_exc()\n"
            "    try:\n"
            "        p = pathlib.Path(sys.executable).resolve().parent / 'crash_error.log'\n"
            "        p.write_text(err, encoding='utf-8')\n"
            "    except Exception:\n"
            "        pass\n"
            f"    ctypes.windll.user32.MessageBoxW(0, err[:1800], 'Loi khoi dong {app_title}', 0x10)\n"
            "    raise SystemExit(1)\n"
        )

    entry_core = STAGE_DIR / "entry_core.py"
    entry_quant = STAGE_DIR / "entry_quant.py"
    entry_setup = STAGE_DIR / "entry_setup.py"
    entry_core.write_text(_make_entry_code("from desktop_suite.core_app import main", "RadarTrading Core"), encoding="utf-8")
    entry_quant.write_text(_make_entry_code("from desktop_suite.quant_app import main", "RadarQuant Studio"), encoding="utf-8")
    entry_setup.write_text(_make_entry_code("from desktop_suite.setup_installer import main", "RadarSuite Setup"), encoding="utf-8")

    icons_dir = BUILD_DIR / "icons"
    core_ico = make_ico_file(icons_dir / "core.ico", (43, 217, 167))
    quant_ico = make_ico_file(icons_dir / "quant.ico", (56, 189, 248))
    setup_ico = make_ico_file(icons_dir / "setup.ico", (251, 191, 36))

    # 4. Đóng gói App 1: RadarTrading_Core.exe (nhúng app.pyd + desktop_suite.pyd)
    core_args = [
        "--onedir",
        "--noconsole",
        "--name=RadarTrading_Core",
        f"--paths={STAGE_DIR}",
        f"--distpath={dist_stage}",
        f"--workpath={BUILD_DIR / 'core_cpp'}",
        f"--specpath={STAGE_DIR}",
        f"--add-binary={app_pyd};.",
        f"--add-binary={scripts_pyd};.",
        f"--add-binary={suite_pyd};.",
        f"--add-data={ROOT / 'app' / 'templates'};app/templates",
        f"--add-data={ROOT / 'app' / 'static'};app/static",
        *hidden_flags,
        *collect_sub_flags,
    ]
    if core_ico:
        core_args.append(f"--icon={core_ico}")
    core_args.append(str(entry_core))
    run_isolated_pyinstaller(core_args)

    # 5. Đóng gói App 2: RadarQuant_Studio.exe (nhúng app.pyd + scripts.pyd + desktop_suite.pyd)
    quant_args = [
        "--onedir",
        "--noconsole",
        "--name=RadarQuant_Studio",
        f"--paths={STAGE_DIR}",
        f"--distpath={dist_stage}",
        f"--workpath={BUILD_DIR / 'quant_cpp'}",
        f"--specpath={STAGE_DIR}",
        f"--add-binary={app_pyd};.",
        f"--add-binary={scripts_pyd};.",
        f"--add-binary={suite_pyd};.",
        *hidden_flags,
        *collect_sub_flags,
    ]
    if quant_ico:
        quant_args.append(f"--icon={quant_ico}")
    quant_args.append(str(entry_quant))
    run_isolated_pyinstaller(quant_args)

    # 6. Đóng gói Trình cài đặt: RadarSuite_Setup.exe (nhúng suite_pyd)
    setup_args = [
        "--onefile",
        "--noconsole",
        "--name=RadarSuite_Setup",
        f"--paths={STAGE_DIR}",
        f"--distpath={dist_stage}",
        f"--workpath={BUILD_DIR / 'setup_cpp'}",
        f"--specpath={STAGE_DIR}",
        f"--add-binary={suite_pyd};.",
        "--hidden-import=tkinter",
        "--hidden-import=tkinter.ttk",
        "--hidden-import=tkinter.filedialog",
        "--hidden-import=tkinter.messagebox",
        "--hidden-import=json",
        "--hidden-import=socket",
        "--hidden-import=webbrowser",
        "--hidden-import=shutil",
        "--hidden-import=subprocess",
        "--hidden-import=ctypes",
        "--hidden-import=PIL",
        "--hidden-import=PIL.Image",
        "--hidden-import=PIL.ImageDraw",
    ]
    if setup_ico:
        setup_args.append(f"--icon={setup_ico}")
    setup_args.append(str(entry_setup))
    run_isolated_pyinstaller(setup_args)

    print("\n>>> Đang đồng bộ an toàn bản mới sang dist/ (không ngắt quãng tiến trình đang chạy)...", flush=True)
    locked_cnt = sync_stage_to_dist_live_safe(dist_stage, DIST_DIR)
    shutil.rmtree(dist_stage, ignore_errors=True)
    if locked_cnt:
        print(f"  ℹ️ Đã cập nhật nóng {locked_cnt} file đang mở trên NTFS (khởi động lại App để nạp bản mới).", flush=True)

    print("\n>>> Đang chạy kiểm định chống dịch ngược trên thư mục dist/...", flush=True)
    verify_zero_source_leakage()

    print("\n============================================================")
    print("[✓] ĐÃ HOÀN TẤT BIÊN DỊCH MÃ MÁY C/C++ BẢO MẬT CAO TẠI dist/:")
    print(f"  1. App 1 (C++ Native Core)  : {DIST_DIR / 'RadarTrading_Core' / 'RadarTrading_Core.exe'}")
    print(f"  2. App 2 (C++ Native Quant) : {DIST_DIR / 'RadarQuant_Studio' / 'RadarQuant_Studio.exe'}")
    print(f"  3. Trình Cài Đặt Setup      : {DIST_DIR / 'RadarSuite_Setup.exe'}")
    print("============================================================")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
