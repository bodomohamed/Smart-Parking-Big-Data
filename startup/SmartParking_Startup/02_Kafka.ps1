$ErrorActionPreference = "Stop"
Set-Location "C:\kafka"
Write-Host "Starting Kafka using C:\kafka\config\server.properties ..." -ForegroundColor Cyan
& ".\bin\windows\kafka-server-start.bat" ".\config\server.properties"
