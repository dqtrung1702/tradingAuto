@echo off
cd /d "%~dp0"
if exist "dist\RadarQuant_Studio\RadarQuant_Studio.exe" (
    start "" "dist\RadarQuant_Studio\RadarQuant_Studio.exe"
) else (
    start "" ".venv\Scripts\pythonw.exe" "desktop_suite\quant_app.py"
)
