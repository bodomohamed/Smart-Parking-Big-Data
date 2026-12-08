$ErrorActionPreference = "Stop"

$Root = "D:\smart_parking_full"
$Startup = Split-Path -Parent $MyInvocation.MyCommand.Path

function Wait-ForPort {
    param(
        [string]$Name,
        [string]$HostName = "localhost",
        [int]$Port,
        [int]$TimeoutSeconds = 180
    )

    Write-Host "Waiting for $Name on $HostName`:$Port ..." -ForegroundColor Cyan
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)

    while ((Get-Date) -lt $deadline) {
        try {
            $client = [System.Net.Sockets.TcpClient]::new()
            $result = $client.BeginConnect($HostName, $Port, $null, $null)
            $connected = $result.AsyncWaitHandle.WaitOne(1000, $false)
            if ($connected -and $client.Connected) {
                $client.EndConnect($result)
                $client.Close()
                Write-Host "$Name is reachable." -ForegroundColor Green
                return
            }
            $client.Close()
        } catch {}
        Start-Sleep -Seconds 2
    }

    throw "$Name did not become reachable on port $Port within $TimeoutSeconds seconds."
}

if (-not (Test-Path $Root)) {
    throw "Project folder not found: $Root"
}

Write-Host "`n=== Smart Parking startup ===" -ForegroundColor Yellow

# 1) MongoDB service
Write-Host "`n[1/5] Starting MongoDB service..." -ForegroundColor Cyan
$mongo = Get-Service -Name "MongoDB" -ErrorAction SilentlyContinue
if (-not $mongo) {
    throw "Windows service 'MongoDB' was not found. Check its actual service name."
}
if ($mongo.Status -ne "Running") {
    Start-Service -Name "MongoDB"
    Start-Sleep -Seconds 3
}
Wait-ForPort -Name "MongoDB" -Port 27017 -TimeoutSeconds 60

# 2) Kafka in its own PowerShell window
Write-Host "`n[2/5] Starting Kafka..." -ForegroundColor Cyan
$kafkaScript = Join-Path $Startup "02_Kafka.ps1"
Start-Process powershell.exe -ArgumentList @(
    "-NoExit", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "`"$kafkaScript`""
)
Wait-ForPort -Name "Kafka" -Port 9092 -TimeoutSeconds 180

# 3) NiFi start (NiFi runs in the background as a service process)
Write-Host "`n[3/5] Starting NiFi..." -ForegroundColor Cyan
& (Join-Path $Startup "03_NiFi.ps1")
Wait-ForPort -Name "NiFi HTTPS" -Port 8443 -TimeoutSeconds 300

Write-Host "Opening NiFi in Chrome..." -ForegroundColor Green
Start-Process "chrome.exe" -ArgumentList "https://localhost:8443/nifi"

# 4) Spark streaming in its own PowerShell window
Write-Host "`n[4/5] Starting Spark Streaming..." -ForegroundColor Cyan
$sparkScript = Join-Path $Startup "04_Spark.ps1"
Start-Process powershell.exe -ArgumentList @(
    "-NoExit", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "`"$sparkScript`""
)

# Give Spark a moment to initialize before opening the dashboard.
Start-Sleep -Seconds 8

# 5) Streamlit dashboard in its own PowerShell window
Write-Host "`n[5/5] Starting Streamlit Dashboard..." -ForegroundColor Cyan
$dashboardScript = Join-Path $Startup "05_Dashboard.ps1"
Start-Process powershell.exe -ArgumentList @(
    "-NoExit", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "`"$dashboardScript`""
)

Write-Host "`nStartup commands have been launched." -ForegroundColor Green
Write-Host "NiFi:      https://localhost:8443/nifi"
Write-Host "Dashboard: http://localhost:8501"
Write-Host "`nKeep the Kafka, Spark, and Dashboard windows open while using the project." -ForegroundColor Yellow
