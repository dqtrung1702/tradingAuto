$ErrorActionPreference = "Continue"
Set-Location c:\Users\trung\Desktop\tradingAuto
$py = ".venv\Scripts\python.exe"
$jobs = @(
  @{n="be_1.0"; a=@("--variant","be","--be","1.0")},
  @{n="be_1.4"; a=@("--variant","be","--be","1.4")}
)
$procs = @()
foreach ($j in $jobs) {
  $dir = "scratch/flow_opt/$($j.n)"
  New-Item -ItemType Directory -Force $dir | Out-Null
  $args = @("scratch/flow_opt/run_variant.py") + $j.a + @("--", "--full", "--manifest-dir", $dir)
  $procs += Start-Process -FilePath $py -ArgumentList $args -RedirectStandardOutput "$dir/run.log" -RedirectStandardError "$dir/err.log" -NoNewWindow -PassThru
}
$procs | Wait-Process
"done"
