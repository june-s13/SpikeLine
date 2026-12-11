# One-command setup and run on Windows PowerShell.
#
#   .\scripts\quickstart.ps1                 # venv, install, full pipeline, open dashboard
#   .\scripts\quickstart.ps1 -SkipDashboard
#   .\scripts\quickstart.ps1 -RawDir "D:\data\vct"
#
# If script execution is blocked, run once:  Set-ExecutionPolicy -Scope CurrentUser RemoteSigned

param(
    [string]$RawDir = "",
    [switch]$SkipDashboard
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

# Python 3.11+ is required. Leave any active virtual environment first, so its Python is not used.
if ($env:VIRTUAL_ENV -and (Get-Command deactivate -ErrorAction SilentlyContinue)) { deactivate }

# Prefer the Windows "py" launcher, which picks the newest installed Python; fall back to "python".
function Get-PythonVersion([string[]]$cmd) {
    try {
        $exe = $cmd[0]; $rest = @($cmd | Select-Object -Skip 1)
        $out = & $exe @rest -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}|{sys.executable}')" 2>$null
        if ($LASTEXITCODE -eq 0 -and $out -match '^(\d+\.\d+)\|(.+)$') { return @{ Version = [version]$Matches[1]; Path = $Matches[2]; Cmd = $cmd } }
    } catch {}
    return $null
}
$candidates = @(@("py", "-3"), @("python"), @("python3")) | ForEach-Object { Get-PythonVersion $_ } | Where-Object { $_ }
$found = $candidates | Where-Object { $_.Version -ge [version]"3.11" } | Sort-Object { $_.Version } -Descending | Select-Object -First 1
if (-not $found) {
    $seen = ($candidates | ForEach-Object { "$($_.Version) at $($_.Path)" }) -join "; "
    if (-not $seen) { $seen = "none" }
    throw "Python 3.11 or newer is required. Found: $seen. Install it from python.org (tick 'Add python.exe to PATH')."
}
Write-Host "Using Python $($found.Version) at $($found.Path)"
$py = $found.Cmd

# Recreate .venv if it was built with an older Python.
if (Test-Path ".venv\Scripts\python.exe") {
    $venv = Get-PythonVersion @(".venv\Scripts\python.exe")
    if (-not $venv -or $venv.Version -lt [version]"3.11") {
        Write-Host "Existing .venv uses an older Python; recreating it..." -ForegroundColor Yellow
        Remove-Item -Recurse -Force ".venv"
    }
}

if (-not (Test-Path ".venv")) {
    Write-Host "Creating virtual environment (.venv)..."
    $exe = $py[0]; $rest = @($py | Select-Object -Skip 1)
    & $exe @rest -m venv .venv
    if ($LASTEXITCODE -ne 0) { throw "Could not create the virtual environment." }
}
. .\.venv\Scripts\Activate.ps1

Write-Host "Installing the project..."
python -m pip install --upgrade pip --quiet
pip install -e ".[dev,dashboard]" --quiet
if ($LASTEXITCODE -ne 0) { throw "Installation failed; see the pip output above." }

if ($RawDir -ne "") { $env:VCT_RAW_DIR = (Resolve-Path $RawDir).Path }
elseif (Test-Path "data\vct_2024") {
    Write-Host "Using the full download in data\." -ForegroundColor Green
    $env:VCT_RAW_DIR = (Resolve-Path "data").Path
}
elseif (-not (Test-Path "..\vct_2024")) {
    Write-Host "No full download in data\ or next to the project; using the committed sample (data\sample)." -ForegroundColor Yellow
    $env:VCT_RAW_DIR = (Resolve-Path "data\sample").Path
}

Write-Host "Running the pipeline (ingest -> quality gate -> dbt build -> DQ report -> publish)..."
vct run
if ($LASTEXITCODE -ne 0) {
    Write-Host "The pipeline stopped at a quality gate. See reports\dq_report.md" -ForegroundColor Yellow
    exit $LASTEXITCODE
}
Write-Host "Data quality report: reports\dq_report.md" -ForegroundColor Green

if (-not $SkipDashboard) {
    Write-Host "Starting the dashboard on http://localhost:8501 (Ctrl+C to stop)..."
    streamlit run dashboard/app.py
}
