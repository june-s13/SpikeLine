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

# Python 3.11+ is required.
$python = (Get-Command python -ErrorAction SilentlyContinue)
if (-not $python) { throw "Python was not found. Install Python 3.11 or newer from python.org." }
$version = & python -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')"
if ([version]$version -lt [version]"3.11") { throw "Python $version found; 3.11 or newer is required." }

if (-not (Test-Path ".venv")) {
    Write-Host "Creating virtual environment (.venv)..."
    python -m venv .venv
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
