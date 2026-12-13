param(
    [ValidateSet("aws", "mock", "")]
    [string]$Mode = "",
    [string]$Profile = "default",
    [string]$Region = "us-east-1",
    [switch]$ForceLogin,
    [switch]$SkipAws
)

$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$BackendDir = Join-Path $RootDir "store-console"
$FrontendDir = Join-Path $BackendDir "frontend"
$PythonExe = Join-Path $RootDir ".env\Scripts\python.exe"
$EnvFile = Join-Path $BackendDir "backend\.env"

$ActiveMode = $Mode
if (-not $ActiveMode -and (Test-Path $EnvFile)) {
    $line = Get-Content $EnvFile | Where-Object { $_ -match "^DATA_MODE=" } | Select-Object -First 1
    if ($line) { $ActiveMode = ($line -split "=", 2)[1].Trim() }
}
if (-not $ActiveMode) { $ActiveMode = "aws" }

if ($ActiveMode -eq "mock" -and -not $ForceLogin) {
    $SkipAws = $true
}

Write-Host "=================================================="
Write-Host "  PricePulse Store Console Launcher"
Write-Host "  Mode:    $ActiveMode"
Write-Host "  Profile: $Profile ($Region)"
Write-Host "=================================================="

if (-not $SkipAws) {
    $env:AWS_PROFILE = $Profile
    $env:AWS_REGION = $Region
    $env:AWS_DEFAULT_REGION = $Region

    if ($ForceLogin) {
        Write-Host "[1/4] Running 'aws login' for profile '$Profile'..."
        aws login --profile $Profile --region $Region
        if ($LASTEXITCODE -ne 0) { throw "aws login failed." }
    } else {
        Write-Host "[1/4] Checking AWS session for profile '$Profile'..."
        aws sts get-caller-identity --profile $Profile --region $Region 2>$null | Out-Null
        if ($LASTEXITCODE -ne 0) {
            Write-Host "AWS session expired or not logged in. Launching 'aws login'..."
            aws login --profile $Profile --region $Region
            if ($LASTEXITCODE -ne 0) { throw "aws login failed." }
        }
    }

    $ident = aws sts get-caller-identity --profile $Profile --region $Region --query "[Account,Arn]" --output text
    if ($LASTEXITCODE -ne 0) { throw "Failed to verify AWS identity after login." }
    Write-Host "Connected AWS Identity: $ident"
} else {
    Write-Host "[1/4] Skipping AWS login check."
}

if (-not (Test-Path $PythonExe)) {
    throw "Python virtualenv not found at $PythonExe"
}
Write-Host "[2/4] Using Python venv: $PythonExe"

if ($Mode) {
    $env:DATA_MODE = $Mode
}

if (-not (Test-Path (Join-Path $FrontendDir "node_modules"))) {
    Write-Host "[3/4] Installing frontend npm dependencies..."
    Push-Location $FrontendDir
    npm install
    Pop-Location
} else {
    Write-Host "[3/4] Frontend dependencies ready."
}

Write-Host "[4/4] Starting FastAPI backend (http://127.0.0.1:8000) and Vite frontend (http://127.0.0.1:5173)..."
$backendProc = $null
$frontendProc = $null

try {
    $backendProc = Start-Process -FilePath $PythonExe `
        -ArgumentList "-m", "uvicorn", "backend.main:app", "--host", "127.0.0.1", "--port", "8000" `
        -WorkingDirectory $BackendDir `
        -NoNewWindow -PassThru

    for ($i = 0; $i -lt 30; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri "http://127.0.0.1:8000/api/health" -UseBasicParsing -TimeoutSec 1
            if ($resp.StatusCode -eq 200) { break }
        } catch {
            Start-Sleep -Milliseconds 500
        }
    }

    $frontendProc = Start-Process -FilePath "npm.cmd" `
        -ArgumentList "run", "dev", "--", "--host", "127.0.0.1", "--port", "5173" `
        -WorkingDirectory $FrontendDir `
        -NoNewWindow -PassThru

    Write-Host ""
    Write-Host "PricePulse Store Console is running:"
    Write-Host "  UI:  http://127.0.0.1:5173/"
    Write-Host "  API: http://127.0.0.1:8000/docs"
    Write-Host "Press Ctrl+C to stop both servers."
    Write-Host ""

    while (-not $backendProc.HasExited -and -not $frontendProc.HasExited) {
        Start-Sleep -Seconds 1
    }
} finally {
    Write-Host "Stopping PricePulse servers..."
    if ($frontendProc -and -not $frontendProc.HasExited) { Stop-Process -Id $frontendProc.Id -Force -ErrorAction SilentlyContinue }
    if ($backendProc -and -not $backendProc.HasExited) { Stop-Process -Id $backendProc.Id -Force -ErrorAction SilentlyContinue }
}
