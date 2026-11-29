@echo off
cd /d "%~dp0"
if exist "dist\RadarTrading_Core\RadarTrading_Core.exe" (
    start "" "dist\RadarTrading_Core\RadarTrading_Core.exe"
) else (
    start "" ".venv\Scripts\pythonw.exe" "desktop_suite\core_app.py"
)
