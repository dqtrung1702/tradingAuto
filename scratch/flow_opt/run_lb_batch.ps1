$ErrorActionPreference = "Continue"
Set-Location c:\Users\trung\Desktop\tradingAuto
$py = ".venv\Scripts\python.exe"
$common = @("--full", "--symbols", "XAUUSDc,USOILc", "--flows", "X2,O2")
$jobs = @(
  @{n="lb_base"; a=@("--variant","base")},
  @{n="lb_htf4h"; a=@("--variant","htf_gate","--htf","4h")},
  @{n="lb_htf3h"; a=@("--variant","htf_gate","--htf","3h")},
  @{n="lb_htf2h"; a=@("--variant","htf_gate","--htf","2h")},
  @{n="lb_macro4h"; a=@("--variant","macro_tf","--macro-tf","4h")}
)
$procs = @()
foreach ($j in $jobs) {
  $dir = "scratch/flow_opt/$($j.n)"
  New-Item -ItemType Directory -Force $dir | Out-Null
  $args = @("scratch/flow_opt/run_variant.py") + $j.a + @("--") + $common + @("--manifest-dir", $dir)
  $procs += Start-Process -FilePath $py -ArgumentList $args -RedirectStandardOutput "$dir/run.log" -RedirectStandardError "$dir/err.log" -NoNewWindow -PassThru
}
$procs | Wait-Process
foreach ($j in $jobs) { "== $($j.n)"; Get-Content "scratch/flow_opt/$($j.n)/run.log" -Encoding utf8 | Select-String -Pattern '^\s+\[(X2|O2)' | ForEach-Object { $_.Line } }
