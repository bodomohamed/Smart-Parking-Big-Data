$ErrorActionPreference = "Stop"
Set-Location "D:\smart_parking_full"
& ".\.venv_spark\Scripts\Activate.ps1"

Write-Host "Starting Streamlit Dashboard..." -ForegroundColor Cyan
python -m streamlit run ".\dashboard\app.py"
