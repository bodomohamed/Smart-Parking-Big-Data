@echo off
title Smart Parking - Startup Launcher
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0START_ALL.ps1"
if errorlevel 1 (
    echo.
    echo Startup finished with an error. Check the PowerShell messages above.
    pause
)
