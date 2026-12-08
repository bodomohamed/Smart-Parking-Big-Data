$ErrorActionPreference = "Stop"
Set-Location "D:\smart_parking_full"

& ".\.venv_spark\Scripts\Activate.ps1"

$env:MONGO_URI = "mongodb://localhost:27017"
if ($env:SPARK_HOME) {
    $env:HADOOP_HOME = $env:SPARK_HOME
}

$ivyJars = Join-Path $env:USERPROFILE ".ivy2.5.2\jars"
if (-not (Test-Path $ivyJars)) {
    throw "Spark dependency JAR folder not found: $ivyJars"
}

$allJars = (Get-ChildItem $ivyJars -Filter "*.jar" | ForEach-Object { $_.FullName }) -join ";"
if ([string]::IsNullOrWhiteSpace($allJars)) {
    throw "No JAR files found in $ivyJars"
}

Write-Host "Starting Smart Parking Spark Streaming..." -ForegroundColor Cyan
spark-submit `
    --driver-class-path "$allJars" `
    --conf "spark.executor.extraClassPath=$allJars" `
    --conf "spark.hadoop.fs.file.impl=org.apache.hadoop.fs.RawLocalFileSystem" `
    ".\spark_mongo\streaming.py"
