@echo off
cd /d "%~dp0.."
python dashboard\launcher.py
if errorlevel 1 pause
