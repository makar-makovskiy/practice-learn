# Data Safety demo for Windows
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

& "$Root\scripts\stop.ps1"
Remove-Item -Recurse -Force -ErrorAction SilentlyContinue data\broker, data\manager
& "$Root\scripts\start.ps1"

$topic = "safety"
Write-Host "Publishing 1000 messages..."
& "$Root\bin\publisher.exe" -topic $topic -count 1000 -prefix safety

Write-Host "Killing broker..."
Stop-Process -Id (Get-Content "$Root\logs\broker.pid") -Force
Start-Sleep -Seconds 1

Write-Host "Restarting broker..."
$p = Start-Process -FilePath "$Root\bin\broker.exe" -ArgumentList "-addr",":8080","-data","$Root\data\broker" -PassThru -WindowStyle Hidden
$p.Id | Out-File "$Root\logs\broker.pid"
Start-Sleep -Seconds 2

Write-Host "Consuming all messages..."
& "$Root\bin\subscriber.exe" -topic $topic -group safety-group -consumer c1 -max 1000 -limit 50

$lines = (Get-Content "$Root\data\broker\$topic.log").Count
Write-Host "Lines in topic file: $lines (expected 1000)"
