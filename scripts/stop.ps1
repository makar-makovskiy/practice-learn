$ErrorActionPreference = "SilentlyContinue"
$Root = Split-Path -Parent $PSScriptRoot

if (Test-Path "$Root\logs\broker.pid") {
    Stop-Process -Id (Get-Content "$Root\logs\broker.pid") -Force
    Remove-Item "$Root\logs\broker.pid"
}
if (Test-Path "$Root\logs\manager.pid") {
    Stop-Process -Id (Get-Content "$Root\logs\manager.pid") -Force
    Remove-Item "$Root\logs\manager.pid"
}
Write-Host "Stopped."
