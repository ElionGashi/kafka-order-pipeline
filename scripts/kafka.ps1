# Start a single-node Kafka (KRaft) broker natively on Windows.
# Needs a JDK 17+ and an extracted Apache Kafka 4.x. Defaults match this PC:
#   $env:JAVA_HOME  = D:\Tools\jdk-21
#   $env:KAFKA_HOME = D:\Tools\kafka
# Data lives in .kafka\ (git-ignored). Delete that folder to reset everything.
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
if (-not $env:JAVA_HOME)  { $env:JAVA_HOME  = 'D:\Tools\jdk-21' }
if (-not $env:KAFKA_HOME) { $env:KAFKA_HOME = 'D:\Tools\kafka' }
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"

$state = Join-Path $root '.kafka'
$data  = Join-Path $state 'data'
$conf  = Join-Path $state 'server.properties'
New-Item -ItemType Directory -Force $state | Out-Null
$template = Get-Content (Join-Path $root 'infra\kafka\server.properties') -Raw
$template.Replace('__LOG_DIR__', $data.Replace([char]92, [char]47)) | Set-Content -Encoding ascii $conf

$bin = Join-Path $env:KAFKA_HOME 'bin\windows'
if (-not (Test-Path (Join-Path $data 'meta.properties'))) {
    $clusterId = (& "$bin\kafka-storage.bat" random-uuid).Trim()
    & "$bin\kafka-storage.bat" format --standalone -t $clusterId -c $conf
}
& "$bin\kafka-server-start.bat" $conf
