# Thiết lập truy cập từ xa riêng tư 100% miễn phí cho RadarTrading qua Tailscale Serve (HTTPS nội bộ Tailnet).
# Chạy bằng PowerShell:  powershell -ExecutionPolicy Bypass -File .\scripts\setup_tailscale_serve.ps1

$ErrorActionPreference = "Stop"

Write-Host "=============================================================" -ForegroundColor Yellow
Write-Host "  RADARTRADING - THIET LAP TRUY CAP TU XA QUA TAILSCALE" -ForegroundColor Yellow
Write-Host "=============================================================" -ForegroundColor Yellow

function Resolve-TailscaleExe {
    $cmd = Get-Command tailscale -ErrorAction SilentlyContinue
    if ($cmd) { return $cmd.Source }
    $defaultPath = "C:\Program Files\Tailscale\tailscale.exe"
    if (Test-Path $defaultPath) { return $defaultPath }
    return $null
}

$tsExe = Resolve-TailscaleExe
if (-not $tsExe) {
    Write-Host "[1/4] Chua tim thay Tailscale tren may. Dang cai dat tu dong qua winget..." -ForegroundColor Cyan
    winget install --id Tailscale.Tailscale -e --accept-package-agreements --accept-source-agreements
    Start-Sleep -Seconds 3
    $tsExe = Resolve-TailscaleExe
    if (-not $tsExe) {
        Write-Host "[!] Vui long khoi dong lai cua so PowerShell (hoac tai tu https://tailscale.com/download/windows) roi chay lai script nay." -ForegroundColor Red
        exit 1
    }
}

Write-Host "[1/4] Da tim thay Tailscale: $tsExe" -ForegroundColor Green

Write-Host "[2/4] Kiem tra trang thai dang nhap Tailscale..." -ForegroundColor Cyan
$statusJson = $null
try {
    $raw = & $tsExe status --json 2>$null
    if ($raw) { $statusJson = $raw | ConvertFrom-Json }
} catch {}

if (-not $statusJson -or $statusJson.BackendState -ne "Running") {
    Write-Host "      -> Trinh duyet se mo ra, hay dang nhap bang tai khoan Google ca nhan cua ban..." -ForegroundColor Yellow
    & $tsExe up
    $raw = & $tsExe status --json
    $statusJson = $raw | ConvertFrom-Json
}

$dnsName = ($statusJson.Self.DNSName).TrimEnd('.')
Write-Host "      -> Da ket noi Tailnet! Ten thiet bi: $dnsName" -ForegroundColor Green

Write-Host "[3/4] Dam bao TAT Funnel cong cong va BAT Tailscale Serve HTTPS rieng tu -> 127.0.0.1:8000..." -ForegroundColor Cyan
try { & $tsExe funnel reset 2>$null | Out-Null } catch {}
& $tsExe serve --bg 8000

if ($LASTEXITCODE -ne 0) {
    Write-Host ""
    Write-Host "[!] Neu Tailscale bao chua bat HTTPS Certificates tren Tailnet:" -ForegroundColor Yellow
    Write-Host "    1. Mo https://login.tailscale.com/admin/dns" -ForegroundColor Yellow
    Write-Host "    2. Bam 'Enable HTTPS' o muc HTTPS Certificates (mien phi 100%)" -ForegroundColor Yellow
    Write-Host "    3. Chay lai script nay." -ForegroundColor Yellow
    exit 1
}

Write-Host "[4/4] Hoan tat! Trang thai Tailscale Serve hien tai:" -ForegroundColor Green
& $tsExe serve status

Write-Host ""
Write-Host "=============================================================" -ForegroundColor Green
Write-Host "  LINK TRUY CAP TU DIEN THOAI / MAY KHAC CUA BAN:" -ForegroundColor Green
Write-Host "  👉 https://$dnsName" -ForegroundColor Yellow
Write-Host "  👉 https://$dnsName/support?tab=report" -ForegroundColor Yellow
Write-Host "=============================================================" -ForegroundColor Green
Write-Host "Luu y:" -ForegroundColor Gray
Write-Host "  - Cai app Tailscale tren Dien thoai (iOS/Android) va dang nhap CUNG Gmail." -ForegroundColor Gray
Write-Host "  - (Tuy chon) Them RADAR_REMOTE_PIN=123456 vao file .env de bat them khoa PIN 2 lop khi mo tu xa." -ForegroundColor Gray
