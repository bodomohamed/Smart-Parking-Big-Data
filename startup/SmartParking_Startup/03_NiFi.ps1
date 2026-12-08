$ErrorActionPreference = "Stop"
Set-Location "C:\nifi\nifi-2.12.0"
Write-Host "Starting NiFi..." -ForegroundColor Cyan
& ".\bin\nifi.cmd" start
Write-Host "NiFi start command submitted. The launcher will wait for port 8443."
