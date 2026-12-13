# Tắt chia sẻ truy cập từ xa Tailscale Serve cho RadarTrading (vẫn giữ app chạy local tại 127.0.0.1:8000).
# Chạy bằng PowerShell:  powershell -ExecutionPolicy Bypass -File .\scripts\stop_tailscale_serve.ps1

$tsExe = (Get-Command tailscale -ErrorAction SilentlyContinue).Source
if (-not $tsExe -and (Test-Path "C:\Program Files\Tailscale\tailscale.exe")) {
    $tsExe = "C:\Program Files\Tailscale\tailscale.exe"
}
if (-not $tsExe) {
    Write-Host "Khong tim thay Tailscale tren may." -ForegroundColor Yellow
    exit 0
}

& $tsExe serve reset
Write-Host "Da tat Tailscale Serve. RadarTrading chi con truy cap cuc bo tai http://127.0.0.1:8000" -ForegroundColor Green
