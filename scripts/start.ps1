$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

New-Item -ItemType Directory -Force -Path bin, data/broker, data/manager, logs | Out-Null

Write-Host "Building..."
go build -o bin/broker.exe ./cmd/broker
go build -o bin/manager.exe ./cmd/manager
go build -o bin/publisher.exe ./cmd/demo/publisher
go build -o bin/subscriber.exe ./cmd/demo/subscriber

Write-Host "Starting broker on :8080..."
$broker = Start-Process -FilePath "$Root\bin\broker.exe" -ArgumentList "-addr", ":8080", "-data", "$Root\data\broker" -PassThru -RedirectStandardOutput "$Root\logs\broker.log" -RedirectStandardError "$Root\logs\broker.err" -WindowStyle Hidden
$broker.Id | Out-File "$Root\logs\broker.pid"
Start-Sleep -Seconds 1

Write-Host "Starting manager on :8081..."
$manager = Start-Process -FilePath "$Root\bin\manager.exe" -ArgumentList "-addr", ":8081", "-registry", "$Root\data\manager\registry.json" -PassThru -RedirectStandardOutput "$Root\logs\manager.log" -RedirectStandardError "$Root\logs\manager.err" -WindowStyle Hidden
$manager.Id | Out-File "$Root\logs\manager.pid"
Start-Sleep -Seconds 1

Write-Host "Registering broker..."
Invoke-RestMethod -Method Post -Uri "http://localhost:8081/api/broker/register" -ContentType "application/json" -Body '{"url":"http://localhost:8080"}' | Out-Null

Write-Host ""
Write-Host "Services started:"
Write-Host "  Broker:  http://localhost:8080"
Write-Host "  Manager: http://localhost:8081/status"
Write-Host ""
Write-Host "Stop with: scripts\stop.ps1"
