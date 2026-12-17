# One command for the whole demo on Windows:
#   powershell -ExecutionPolicy Bypass -File scripts\dev.ps1
# 1. starts Kafka (KRaft) in its own window if nothing listens on :9092
# 2. builds the React app, creates the topics
# 3. runs the worker in the background and the API in the foreground
# Then open http://localhost:8000. Ctrl+C stops the API and the worker;
# Kafka keeps running in its window (close that window to stop it).
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot

function Test-Port([int]$port) {
    $client = New-Object Net.Sockets.TcpClient
    try { $client.Connect('127.0.0.1', $port); return $true } catch { return $false } finally { $client.Dispose() }
}

if (-not (Test-Port 9092)) {
    Write-Host 'Starting Kafka (KRaft) in a new window...'
    Start-Process powershell -ArgumentList '-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', "$root\scripts\kafka.ps1"
    $deadline = (Get-Date).AddSeconds(90)
    while (-not (Test-Port 9092)) {
        if ((Get-Date) -gt $deadline) { throw 'Kafka did not start on :9092 within 90s; check its window.' }
        Start-Sleep -Milliseconds 500
    }
}
Write-Host 'Kafka is up on localhost:9092'

Push-Location "$root\frontend"
try {
    if (-not (Test-Path node_modules)) { npm ci }
    npm run build
} finally { Pop-Location }

Push-Location "$root\backend"
$worker = $null
try {
    uv run orderpipe-topics
    $worker = Start-Process uv -ArgumentList 'run', 'orderpipe-worker' -NoNewWindow -PassThru
    Write-Host 'Open http://localhost:8000'
    uv run orderpipe-api
} finally {
    if ($worker -and -not $worker.HasExited) { Stop-Process -Id $worker.Id -Force }
    Pop-Location
}
